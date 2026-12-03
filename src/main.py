"""Entrypoint do Job Alert Bot Multi-Usuário Escalonável (WhatsApp + Evolution API)."""

from __future__ import annotations

import argparse
import inspect
import logging
import re
import signal
import sys
import threading
import time
from collections import deque
from types import FrameType
from zoneinfo import ZoneInfo

from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.interval import IntervalTrigger
from loguru import logger
from pydantic import ValidationError

from src import __version__
from src.config import Settings, load_settings
from src.database import JobDatabase, UserProfile
from src.filter import FilterResult, JobFilter
from src.formatter import MessageFormatter
from src.scraper import JobListing, JobScraper, normalize_text
from src.whatsapp import (
    IncomingMessage,
    WhatsAppClient,
    WhatsAppWebhookServer,
    canonical_user_id,
    is_authorized_sender,
    is_ignored_jid,
)

SEARCH_CMD_ALIASES: frozenset[str] = frozenset({"/palavras", "/palavra", "/keywords", "/busca"})
REQUIRED_CMD_ALIASES: frozenset[str] = frozenset(
    {"/obrigatorias", "/obrigatoria", "/req", "/exigir"}
)
EXCLUDE_CMD_ALIASES: frozenset[str] = frozenset(
    {"/descarte", "/descartar", "/negativas", "/negativa", "/excluir", "/bloquear"}
)
GREETING_TRIGGERS: frozenset[str] = frozenset(
    {"oi", "ola", "olá", "bom dia", "boa tarde", "boa noite", "menu", "inicio", "início", "start", "/start"}
)

BR_STATES: frozenset[str] = frozenset(
    {
        "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA", "MT", "MS", "MG",
        "PA", "PB", "PR", "PE", "PI", "RJ", "RN", "RS", "RO", "RR", "SC", "SP", "SE", "TO",
    }
)


def format_city_input(raw_city: str) -> str:
    """Limpa e formata a cidade digitada pelo usuário (ex.: 'fortaleza - ce' -> 'Fortaleza, CE')."""
    cleaned = re.sub(r"\s+", " ", (raw_city or "")).strip(" -•*`\"'.,;")
    if not cleaned:
        return ""
    # Converte separador ' - UF' ou '/UF' para ', UF'
    cleaned = re.sub(r"\s*[-/]\s*([A-Za-z]{2})$", r", \1", cleaned)
    # Se terminou com ' UF' separado por espaço (ex.: 'fortaleza ce'), coloca vírgula
    match_space_uf = re.match(r"^(.+?)\s+([A-Za-z]{2})$", cleaned)
    if match_space_uf and match_space_uf.group(2).upper() in BR_STATES and "," not in cleaned:
        cleaned = f"{match_space_uf.group(1)}, {match_space_uf.group(2)}"

    parts = [p.strip() for p in cleaned.split(",") if p.strip()]
    formatted_parts: list[str] = []
    lower_connectors = {"de", "da", "do", "das", "dos", "e"}
    for idx, part in enumerate(parts):
        if idx > 0 and len(part) == 2 and part.upper() in BR_STATES:
            formatted_parts.append(part.upper())
        else:
            words = part.split()
            titled = [
                w.lower() if (i > 0 and w.lower() in lower_connectors) else w.capitalize()
                for i, w in enumerate(words)
            ]
            formatted_parts.append(" ".join(titled))
    return ", ".join(formatted_parts)


def parse_cities_input(raw_text: str) -> list[str]:
    """Separa 1 ou mais cidades informadas por `;`, quebra de linha ou `,` preservando `, UF`.

    Exemplos suportados:
    - 'Fortaleza, CE' -> ['Fortaleza, CE']
    - 'Fortaleza, CE; Caucaia, CE; Maracanaú, CE' -> ['Fortaleza, CE', 'Caucaia, CE', 'Maracanaú, CE']
    - 'Fortaleza, CE, Maracanaú, CE' -> ['Fortaleza, CE', 'Maracanaú, CE']
    - 'Fortaleza - CE, Recife - PE' -> ['Fortaleza, CE', 'Recife, PE']
    - 'Fortaleza, Caucaia, Eusébio' -> ['Fortaleza', 'Caucaia', 'Eusébio']
    """
    segments = re.split(r"[;\n|]+", raw_text or "")
    raw_cities: list[str] = []

    for seg in segments:
        seg_clean = seg.strip()
        if not seg_clean:
            continue
        comma_tokens = [tok.strip() for tok in seg_clean.split(",") if tok.strip()]
        merged: list[str] = []
        for tok in comma_tokens:
            tok_upper = tok.upper()
            # Reanexa UF de 2 letras ou 'Brasil' à cidade anterior (ex.: 'Fortaleza' + 'CE')
            if merged and (
                (len(tok) == 2 and tok_upper in BR_STATES)
                or tok_upper in {"BRASIL", "BRAZIL"}
            ):
                merged[-1] = f"{merged[-1]}, {tok}"
            else:
                merged.append(tok)
        raw_cities.extend(merged)

    formatted: list[str] = []
    seen: set[str] = set()
    for item in raw_cities:
        city = format_city_input(item)
        if len(city) < 3 or len(city) > 80:
            continue
        key = normalize_text(city)
        if key and key not in seen:
            seen.add(key)
            formatted.append(city)
    return formatted


def parse_keywords_input(raw_text: str) -> list[str]:
    """Separa termos digitados pelo usuário por vírgula, ponto e vírgula ou quebra de linha."""
    parts = re.split(r"[,;\n]+", raw_text or "")
    cleaned: list[str] = []
    seen: set[str] = set()
    for part in parts:
        term = re.sub(r"\s+", " ", part).strip(" -•*`\"'")
        if len(term) < 2:
            continue
        key = normalize_text(term)
        if key and key not in seen:
            seen.add(key)
            cleaned.append(term)
    return cleaned


class _InterceptHandler(logging.Handler):
    """Redireciona logs da stdlib (APScheduler, httpx, jobspy) para a loguru."""

    def emit(self, record: logging.LogRecord) -> None:
        try:
            level: str | int = logger.level(record.levelname).name
        except ValueError:
            level = record.levelno

        frame = inspect.currentframe()
        depth = 0
        while frame is not None and (depth == 0 or frame.f_code.co_filename == logging.__file__):
            frame = frame.f_back
            depth += 1

        logger.opt(depth=depth, exception=record.exc_info).log(level, record.getMessage())


def setup_logging(settings: Settings) -> None:
    """Configura loguru com saída colorida no console e rotação de arquivos em logs/bot.log."""
    settings.log_file.parent.mkdir(parents=True, exist_ok=True)
    logger.remove()

    logger.add(
        sys.stdout,
        level=settings.log_level,
        colorize=True,
        backtrace=False,
        diagnose=False,
        format=(
            "<green>{time:YYYY-MM-DD HH:mm:ss}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - "
            "<level>{message}</level>"
        ),
    )

    logger.add(
        str(settings.log_file),
        level=settings.log_level,
        rotation=settings.log_rotation,
        retention=settings.log_retention,
        compression="zip",
        encoding="utf-8",
        enqueue=True,
        backtrace=True,
        diagnose=False,
        format=(
            "{time:YYYY-MM-DD HH:mm:ss.SSS} | {level: <8} | "
            "{name}:{function}:{line} - {message}"
        ),
    )

    logging.basicConfig(handlers=[_InterceptHandler()], level=logging.WARNING, force=True)
    logging.getLogger("apscheduler").setLevel(logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


class JobAlertBot:
    """Orquestrador multiusuário escalável: coleta compartilhada + filtros e envios individuais."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.db = JobDatabase(settings.db_path, database_url=settings.database_url)
        self.scraper = JobScraper(settings)
        self.job_filter = JobFilter(settings)
        self.formatter = MessageFormatter(settings)
        self.whatsapp = WhatsAppClient(settings)
        self.webhook_server: WhatsAppWebhookServer | None = None
        self._cycle_lock = threading.Lock()
        self._processed_msg_lock = threading.Lock()
        self._processed_msg_ids: deque[str] = deque(maxlen=1000)
        self._processed_msg_set: set[str] = set()
        self._manual_search_ts: dict[str, float] = {}
        self._state_lock = threading.Lock()
        self._active_search_users: set[str] = set()
        self._cancelled_users: set[str] = set()

    def initialize(self) -> None:
        """Inicializa o banco multiusuário e migra eventual base legada sem perder dados."""
        self.db.init_db()

        owner = self.settings.admin_whatsapp or self.settings.whatsapp_recipient
        if owner:
            owner_id = canonical_user_id(owner)
            self.db.migrate_legacy_single_user(
                owner_id=owner_id,
                owner_reply_jid=owner,
                default_location=self.settings.location,
                default_work_models=self.settings.work_models,
            )

        stats = self.db.get_global_stats()
        logger.info(
            "Job Alert Bot v{} (Multi-Usuário={}) inicializado | local_padrão='{}' | "
            "usuários={} ({} ativos) | termos_únicos={} | enviadas={}",
            __version__,
            self.settings.multi_user_mode,
            self.settings.location,
            stats["total_users"],
            stats["active_users"],
            stats["unique_keywords"],
            stats["sent_jobs"],
        )

    def start_webhook(self) -> None:
        """Inicia o servidor webhook local e registra a URL na Evolution API."""
        if not self.settings.webhook_enabled:
            return
        self.webhook_server = WhatsAppWebhookServer(
            host=self.settings.webhook_host,
            port=self.settings.webhook_port,
            on_message=self.handle_incoming_message,
        )
        self.webhook_server.start()
        self.whatsapp.configure_webhook(self.settings.webhook_public_url)

    def _is_admin(self, remote_jid: str) -> bool:
        admin = self.settings.admin_whatsapp
        return bool(admin and is_authorized_sender(remote_jid, admin))

    def _request_stop_for_user(self, user_id: str) -> bool:
        """Sinaliza parada imediata para um usuário; retorna True se havia busca ativa agora."""
        with self._state_lock:
            self._cancelled_users.add(user_id)
            return user_id in self._active_search_users

    def _clear_stop_for_user(self, user_id: str) -> None:
        with self._state_lock:
            self._cancelled_users.discard(user_id)

    def _is_user_stopped(self, user_id: str) -> bool:
        with self._state_lock:
            return user_id in self._cancelled_users

    # ------------------------------------------------------------------
    # Entrada de mensagens no WhatsApp (qualquer pessoa no modo multiusuário)
    # ------------------------------------------------------------------
    def handle_incoming_message(self, incoming: IncomingMessage) -> None:
        """Recebe e processa mensagens individuais de qualquer usuário autorizado."""
        if is_ignored_jid(incoming.remote_jid, allow_groups=self.settings.allow_groups):
            return

        if incoming.from_me and not self.settings.allow_self_chat:
            return

        if self.whatsapp.was_sent_by_bot(incoming.message_id, incoming.text, incoming.from_me):
            return

        if not self.settings.multi_user_mode:
            target = self.settings.whatsapp_recipient or ""
            if not is_authorized_sender(incoming.remote_jid, target):
                return

        if incoming.message_id:
            with self._processed_msg_lock:
                if incoming.message_id in self._processed_msg_set:
                    return
                if len(self._processed_msg_ids) == self._processed_msg_ids.maxlen:
                    oldest = self._processed_msg_ids.popleft()
                    self._processed_msg_set.discard(oldest)
                self._processed_msg_ids.append(incoming.message_id)
                self._processed_msg_set.add(incoming.message_id)

        user_id = canonical_user_id(incoming.remote_jid)

        # Usuários expulsos/banidos pelo admin são ignorados silenciosamente (exceto o próprio admin)
        if not self._is_admin(incoming.remote_jid) and self.db.is_user_banned(user_id):
            logger.info("Mensagem ignorada de usuário banido: {}", user_id)
            return

        user, is_new = self.db.get_or_create_user(
            user_id=user_id,
            reply_jid=incoming.remote_jid,
            display_name=incoming.push_name,
            default_location=self.settings.location,
            default_work_models=self.settings.work_models,
        )

        text = incoming.text.strip()
        norm_full = normalize_text(text)
        first_token = norm_full.split(" ", 1)[0] if norm_full else ""
        rest_raw = text.split(" ", 1)[1].strip() if " " in text else ""

        logger.info(
            "Mensagem recebida | user={} ({}) | novo={} | texto={!r}",
            user.user_id,
            user.display_name or "-",
            is_new,
            text,
        )

        # Novo usuário chegando pela primeira vez -> Passo 1: perguntar a cidade!
        if is_new:
            self.db.set_user_step(user.user_id, "onboarding_city")
            self.whatsapp.send_text(
                self.formatter.format_welcome_city_prompt(display_name=user.display_name),
                recipient=user.reply_jid,
            )
            return

        # Cancelar fluxo interativo pendente
        if norm_full in {"cancelar", "/cancelar", "sair"}:
            self.db.set_user_step(user.user_id, "")
            self.whatsapp.send_text(
                "ℹ️ Edição cancelada. Suas configurações anteriores foram mantidas.",
                recipient=user.reply_jid,
            )
            return

        # Comandos exclusivos da categoria Admin (definido em ADMIN_WHATSAPP)
        is_admin = self._is_admin(incoming.remote_jid)
        if is_admin:
            if first_token == "/admin":
                self.db.set_user_step(user.user_id, "admin_menu")
                stats = self.db.get_global_stats()
                self.whatsapp.send_text(
                    self.formatter.format_admin_menu(stats),
                    recipient=user.reply_jid,
                )
                return

            if first_token == "/stats":
                self.db.set_user_step(user.user_id, "")
                stats = self.db.get_global_stats()
                self.whatsapp.send_text(
                    self.formatter.format_admin_stats(stats),
                    recipient=user.reply_jid,
                )
                return

            if first_token in {"/usuarios", "/numeros", "/clientes"}:
                self.db.set_user_step(user.user_id, "")
                users_summary = self.db.list_all_users_summary()
                for msg in self.formatter.format_admin_users_list(users_summary):
                    self.whatsapp.send_text(msg, recipient=user.reply_jid)
                return

            if first_token in {"/expulsar", "/banir", "/kick", "/removerusuario"}:
                self.db.set_user_step(user.user_id, "")
                if not rest_raw:
                    self.db.set_user_step(user.user_id, "admin_expel")
                    self.whatsapp.send_text(
                        "🚫 *Expulsar número do bot*\nEnvie o número que deseja expulsar (ex.: `5585999999999` ou `85999999999`) ou `cancelar`.",
                        recipient=user.reply_jid,
                    )
                    return
                self._admin_expel_number(user, rest_raw)
                return

            if first_token == "/banidos":
                self.db.set_user_step(user.user_id, "")
                banned = self.db.list_banned_users()
                self.whatsapp.send_text(
                    self.formatter.format_admin_banned_list(banned),
                    recipient=user.reply_jid,
                )
                return

            if first_token in {"/desbanir", "/unban", "/liberar"}:
                self.db.set_user_step(user.user_id, "")
                if not rest_raw:
                    self.db.set_user_step(user.user_id, "admin_unban")
                    banned = self.db.list_banned_users()
                    self.whatsapp.send_text(
                        self.formatter.format_admin_banned_list(banned)
                        + "\n\nEnvie o número que deseja liberar ou `cancelar`.",
                        recipient=user.reply_jid,
                    )
                    return
                self._admin_unban_number(user, rest_raw)
                return

        # Comandos globais por usuário
        if first_token in {"/ajuda", "/help", "ajuda"}:
            self.db.set_user_step(user.user_id, "")
            self.whatsapp.send_text(
                self.formatter.format_help_message(
                    locations=user.locations,
                    is_admin=self._is_admin(incoming.remote_jid),
                ),
                recipient=user.reply_jid,
            )
            return

        if first_token in {"/filtros", "/config", "/listar", "/lista"}:
            self.db.set_user_step(user.user_id, "")
            criteria = self.db.get_user_criteria(user.user_id)
            self.whatsapp.send_text(
                self.formatter.format_all_criteria(
                    criteria["search"],
                    criteria["required"],
                    criteria["exclude"],
                    locations=user.locations,
                    active=user.active,
                ),
                recipient=user.reply_jid,
            )
            return

        if first_token in {"/editar", "/configurar", "/alterar"}:
            criteria = self.db.get_user_criteria(user.user_id)
            self.db.set_user_step(user.user_id, "choose_category")
            self.whatsapp.send_text(
                self.formatter.format_edit_menu(
                    criteria["search"],
                    criteria["required"],
                    criteria["exclude"],
                    locations=user.locations,
                ),
                recipient=user.reply_jid,
            )
            return

        if first_token in {"/parar", "/pararbusca", "/stop"}:
            was_running = self._request_stop_for_user(user.user_id)
            self.db.set_user_step(user.user_id, "")
            if was_running:
                self.whatsapp.send_text(
                    "⏹️ *Rodada atual interrompida!* Nenhum outro alerta será enviado agora.\n"
                    f"Na próxima busca automática (em ~{self.settings.scrape_interval_minutes} min) continuo enviando novas vagas normalmente. "
                    "_(Se quiser pausar por tempo indeterminado, envie `/pausar`.)_",
                    recipient=user.reply_jid,
                )
            else:
                # Limpa a flag já que não havia nenhuma rodada ativa para interromper
                self._clear_stop_for_user(user.user_id)
                self.whatsapp.send_text(
                    "ℹ️ Nenhuma busca está enviando vagas para você neste momento.\n"
                    "Se quiser pausar as próximas buscas automáticas, envie `/pausar`.",
                    recipient=user.reply_jid,
                )
            return

        if first_token in {"/pausar", "/pause"}:
            self._request_stop_for_user(user.user_id)
            self.db.set_user_active(user.user_id, False)
            self.db.set_user_step(user.user_id, "")
            self.whatsapp.send_text(
                "⏸️ *Alertas pausados!* Suas palavras-chave continuam salvas.\n"
                "Envie `/retomar` quando quiser voltar a receber vagas.",
                recipient=user.reply_jid,
            )
            return

        if first_token in {"/retomar", "/ativar", "/resume"}:
            self._clear_stop_for_user(user.user_id)
            self.db.set_user_active(user.user_id, True)
            self.db.set_user_step(user.user_id, "")
            self.whatsapp.send_text(
                "▶️ *Alertas retomados!* Você voltará a receber novas vagas automaticamente (ou envie `/buscar` para pesquisar agora).",
                recipient=user.reply_jid,
            )
            return

        if first_token in {"/cidade", "/cidades", "/local", "/locais"}:
            if not rest_raw:
                self.db.set_user_step(user.user_id, "edit_city")
                self.whatsapp.send_text(
                    self.formatter.format_edit_category_prompt("city", [], locations=user.locations),
                    recipient=user.reply_jid,
                )
                return
            self.db.set_user_step(user.user_id, "")
            self._handle_city_subcommand(user, rest_raw)
            return

        if first_token in {"/buscar", "/pesquisar", "/agora"}:
            self.db.set_user_step(user.user_id, "")
            if not self.db.get_user_keywords(user.user_id):
                self.db.set_user_step(user.user_id, "onboarding_keywords")
                self.whatsapp.send_text(
                    self.formatter.format_welcome_keywords_prompt(
                        locations=user.locations,
                        display_name=user.display_name,
                    ),
                    recipient=user.reply_jid,
                )
                return
            if not self._check_manual_cooldown(user):
                return
            self._clear_stop_for_user(user.user_id)
            self.db.set_user_active(user.user_id, True)
            self.whatsapp.send_text(
                f"🔎 *Pesquisando novas vagas para você em {user.locations_display}...* _(envie `/parar` se quiser interromper)_",
                recipient=user.reply_jid,
            )
            self._trigger_user_background_cycle(user.user_id)
            return

        # Comandos diretos das 3 listas
        if first_token in SEARCH_CMD_ALIASES:
            self.db.set_user_step(user.user_id, "")
            self._handle_search_subcommand(user, rest_raw)
            return

        if first_token in REQUIRED_CMD_ALIASES:
            self.db.set_user_step(user.user_id, "")
            self._handle_rule_subcommand(user, "required", rest_raw)
            return

        if first_token in EXCLUDE_CMD_ALIASES:
            self.db.set_user_step(user.user_id, "")
            self._handle_rule_subcommand(user, "exclude", rest_raw)
            return

        if first_token in {"/add", "/adicionar"}:
            self.db.set_user_step(user.user_id, "")
            self._save_user_keywords_and_notify(user, rest_raw, replace=False)
            return

        if first_token in {"/definir", "/set"}:
            self.db.set_user_step(user.user_id, "")
            self._save_user_keywords_and_notify(user, rest_raw, replace=True)
            return

        if first_token in {"/remover", "/remove", "/del"}:
            self.db.set_user_step(user.user_id, "")
            self._remove_user_keywords(user, rest_raw)
            return

        if first_token in {"/limpar", "/clear"}:
            self.db.set_user_step(user.user_id, "")
            self._clear_user_keywords(user)
            return

        # Fluxo guiado da categoria Admin
        if is_admin and user.step in {"admin_menu", "admin_expel", "admin_unban"}:
            self._handle_admin_step(user, text, norm_full)
            return

        # Fluxo guiado `/editar`
        if user.step in {"choose_category", "edit_search", "edit_required", "edit_exclude", "edit_city"}:
            self._handle_guided_edit_step(user, text, norm_full)
            return

        # Passo 1 do onboarding: aguardando o usuário escolher 1 ou mais cidades
        if user.step == "onboarding_city":
            if norm_full in GREETING_TRIGGERS or text.startswith("/"):
                self.whatsapp.send_text(
                    self.formatter.format_welcome_city_prompt(display_name=user.display_name),
                    recipient=user.reply_jid,
                )
                return
            cities = parse_cities_input(text)
            if not cities:
                self.whatsapp.send_text(
                    "ℹ️ Informe ao menos uma cidade válida (ex.: `Fortaleza, CE` ou `Fortaleza, CE; Caucaia, CE`).",
                    recipient=user.reply_jid,
                )
                return
            saved_cities, _ = self.db.replace_user_locations(
                user.user_id,
                cities,
                max_cities=self.settings.max_cities_per_user,
            )
            self.db.set_user_step(user.user_id, "onboarding_keywords")
            self.whatsapp.send_text(
                self.formatter.format_welcome_keywords_prompt(
                    locations=saved_cities,
                    display_name=user.display_name,
                    city_just_saved=True,
                ),
                recipient=user.reply_jid,
            )
            return

        # Passo 2 do onboarding (ou usuário sem palavras-chave ainda)
        existing_keywords = self.db.get_user_keywords(user.user_id)
        if user.step in {"onboarding", "onboarding_keywords"} or not existing_keywords:
            if norm_full in GREETING_TRIGGERS or text.startswith("/"):
                self.whatsapp.send_text(
                    self.formatter.format_welcome_keywords_prompt(
                        locations=user.locations,
                        display_name=user.display_name,
                    ),
                    recipient=user.reply_jid,
                )
                return
            self._save_user_keywords_and_notify(user, text, replace=False)
            return

        # Saudação de usuário que já tem cadastro -> mostra resumo + atalhos
        if norm_full in GREETING_TRIGGERS:
            criteria = self.db.get_user_criteria(user.user_id)
            self.whatsapp.send_text(
                self.formatter.format_all_criteria(
                    criteria["search"],
                    criteria["required"],
                    criteria["exclude"],
                    locations=user.locations,
                    active=user.active,
                ),
                recipient=user.reply_jid,
            )
            return

        if text.startswith("/"):
            self.whatsapp.send_text(
                "ℹ️ Comando não reconhecido. Envie `/editar` ou `/ajuda`.",
                recipient=user.reply_jid,
            )

    @staticmethod
    def _normalize_admin_target_number(raw_number: str) -> tuple[str, str]:
        """Converte número digitado pelo admin (com ou sem 55/traços) para `(user_id, display)`."""
        digits = re.sub(r"\D+", "", raw_number or "")
        if len(digits) in {10, 11}:
            digits = "55" + digits
        if len(digits) < 10:
            return "", ""
        return canonical_user_id(digits), digits

    def _handle_admin_step(self, admin_user: UserProfile, raw_text: str, norm_text: str) -> None:
        if admin_user.step == "admin_menu":
            if norm_text in {"0", "cancelar", "sair"}:
                self.db.set_user_step(admin_user.user_id, "")
                self.whatsapp.send_text("ℹ️ Saiu do painel admin.", recipient=admin_user.reply_jid)
                return
            if norm_text == "1":
                self.db.set_user_step(admin_user.user_id, "")
                stats = self.db.get_global_stats()
                self.whatsapp.send_text(
                    self.formatter.format_admin_stats(stats),
                    recipient=admin_user.reply_jid,
                )
                return
            if norm_text == "2":
                self.db.set_user_step(admin_user.user_id, "")
                users_summary = self.db.list_all_users_summary()
                for msg in self.formatter.format_admin_users_list(users_summary):
                    self.whatsapp.send_text(msg, recipient=admin_user.reply_jid)
                return
            if norm_text == "3":
                self.db.set_user_step(admin_user.user_id, "admin_expel")
                users_summary = self.db.list_all_users_summary()
                for msg in self.formatter.format_admin_users_list(users_summary):
                    self.whatsapp.send_text(msg, recipient=admin_user.reply_jid)
                self.whatsapp.send_text(
                    "🚫 Digite o *número* que deseja expulsar (ex.: `5585999999999` ou `85999999999`) ou `cancelar`:",
                    recipient=admin_user.reply_jid,
                )
                return
            if norm_text == "4":
                self.db.set_user_step(admin_user.user_id, "admin_unban")
                banned = self.db.list_banned_users()
                text_out = self.formatter.format_admin_banned_list(banned)
                if banned:
                    text_out += "\n\nDigite o número que deseja liberar ou `cancelar`:"
                else:
                    self.db.set_user_step(admin_user.user_id, "")
                self.whatsapp.send_text(text_out, recipient=admin_user.reply_jid)
                return

            self.whatsapp.send_text(
                "ℹ️ Opção inválida. Responda com `1` (estatísticas), `2` (listar números), `3` (expulsar), `4` (banidos/desbanir) ou `0` (sair).",
                recipient=admin_user.reply_jid,
            )
            return

        if admin_user.step == "admin_expel":
            self.db.set_user_step(admin_user.user_id, "")
            self._admin_expel_number(admin_user, raw_text)
            return

        if admin_user.step == "admin_unban":
            self.db.set_user_step(admin_user.user_id, "")
            self._admin_unban_number(admin_user, raw_text)
            return

    def _admin_expel_number(self, admin_user: UserProfile, raw_number: str) -> None:
        target_id, display_num = self._normalize_admin_target_number(raw_number)
        if not target_id:
            self.whatsapp.send_text(
                "ℹ️ Número inválido. Envie ex.: `/expulsar 5585999999999` ou `/expulsar 85999999999`.",
                recipient=admin_user.reply_jid,
            )
            return
        if target_id == admin_user.user_id:
            self.whatsapp.send_text(
                "🛡️ Você não pode expulsar o próprio número administrador.",
                recipient=admin_user.reply_jid,
            )
            return

        self._request_stop_for_user(target_id)
        existed = self.db.ban_and_expel_user(target_id, raw_number=display_num)
        logger.warning("Admin {} expulsou/baniu o número {} (user_id={}).", admin_user.user_id, display_num, target_id)
        if existed:
            self.whatsapp.send_text(
                f"🚫 *Número `{display_num}` expulso e bloqueado com sucesso!*\n"
                "Todos os filtros e buscas dele foram removidos e novas mensagens dele serão ignoradas.\n"
                f"_(Se quiser liberar depois, envie `/desbanir {display_num}`.)_",
                recipient=admin_user.reply_jid,
            )
        else:
            self.whatsapp.send_text(
                f"🚫 *Número `{display_num}` adicionado à lista de bloqueio!*\n"
                "Ele não estava cadastrado, mas agora está impedido de usar o bot.\n"
                f"_(Para liberar, envie `/desbanir {display_num}`.)_",
                recipient=admin_user.reply_jid,
            )

    def _admin_unban_number(self, admin_user: UserProfile, raw_number: str) -> None:
        target_id, display_num = self._normalize_admin_target_number(raw_number)
        if not target_id:
            self.whatsapp.send_text(
                "ℹ️ Número inválido. Envie ex.: `/desbanir 5585999999999`.",
                recipient=admin_user.reply_jid,
            )
            return
        removed = self.db.unban_user(target_id)
        if removed:
            self._clear_stop_for_user(target_id)
            logger.info("Admin {} desbaniu o número {} (user_id={}).", admin_user.user_id, display_num, target_id)
            self.whatsapp.send_text(
                f"✅ *Número `{display_num}` liberado!* Ele já pode voltar a mandar mensagem e usar o bot.",
                recipient=admin_user.reply_jid,
            )
        else:
            self.whatsapp.send_text(
                f"ℹ️ O número `{display_num}` não estava na lista de banidos.",
                recipient=admin_user.reply_jid,
            )

    def _check_manual_cooldown(self, user: UserProfile) -> bool:
        cooldown_sec = self.settings.manual_search_cooldown_minutes * 60
        if cooldown_sec <= 0:
            return True
        now = time.monotonic()
        last = self._manual_search_ts.get(user.user_id, 0.0)
        remaining = cooldown_sec - (now - last)
        if remaining > 0:
            mins = max(1, int(remaining // 60) + 1)
            self.whatsapp.send_text(
                f"ℹ️ Aguarde cerca de *{mins} min* antes de solicitar outra busca manual (as buscas automáticas continuam normalmente!).",
                recipient=user.reply_jid,
            )
            return False
        self._manual_search_ts[user.user_id] = now
        return True

    def _handle_guided_edit_step(self, user: UserProfile, raw_text: str, norm_text: str) -> None:
        if user.step == "choose_category":
            mapping = {
                "1": "search",
                "palavras": "search",
                "busca": "search",
                "2": "required",
                "obrigatorias": "required",
                "3": "exclude",
                "descarte": "exclude",
                "negativas": "exclude",
                "4": "city",
                "cidade": "city",
            }
            if norm_text in {"0", "cancelar"}:
                self.db.set_user_step(user.user_id, "")
                self.whatsapp.send_text("ℹ️ Edição cancelada.", recipient=user.reply_jid)
                return

            category = mapping.get(norm_text)
            if not category:
                self.whatsapp.send_text(
                    "ℹ️ Opção inválida. Responda com `1` (busca), `2` (obrigatórias), `3` (descarte), `4` (cidade) ou `0` (cancelar).",
                    recipient=user.reply_jid,
                )
                return

            self.db.set_user_step(user.user_id, f"edit_{category}")
            criteria = self.db.get_user_criteria(user.user_id)
            terms = criteria.get(category, [])
            self.whatsapp.send_text(
                self.formatter.format_edit_category_prompt(category, terms, locations=user.locations),
                recipient=user.reply_jid,
            )
            return

        category = user.step.removeprefix("edit_")
        self.db.set_user_step(user.user_id, "")

        if category == "city":
            self._handle_city_subcommand(user, raw_text)
            return

        sub_first = norm_text.split(" ", 1)[0] if norm_text else ""
        sub_rest = raw_text.split(" ", 1)[1].strip() if " " in raw_text else ""

        if category == "search":
            if norm_text == "limpar":
                self._clear_user_keywords(user)
            elif sub_first in {"add", "adicionar"}:
                self._save_user_keywords_and_notify(user, sub_rest, replace=False)
            elif sub_first in {"remover", "remove", "del"}:
                self._remove_user_keywords(user, sub_rest)
            elif sub_first in {"definir", "set"}:
                self._save_user_keywords_and_notify(user, sub_rest, replace=True)
            else:
                self._save_user_keywords_and_notify(user, raw_text, replace=True)
            return

        if category in {"required", "exclude"}:
            if norm_text == "limpar":
                self._handle_rule_subcommand(user, category, "limpar")
            elif sub_first in {"add", "adicionar", "definir", "set", "remover", "remove", "del"}:
                self._handle_rule_subcommand(user, category, raw_text)
            else:
                self._handle_rule_subcommand(user, category, f"definir {raw_text}")

    def _handle_city_subcommand(self, user: UserProfile, raw_input: str) -> None:
        norm = normalize_text(raw_input)
        action = norm.split(" ", 1)[0] if norm else ""
        args = raw_input.split(" ", 1)[1].strip() if " " in raw_input else ""
        has_keywords = bool(self.db.get_user_keywords(user.user_id))

        if action in {"add", "adicionar"}:
            cities = parse_cities_input(args)
            if not cities:
                self.whatsapp.send_text(
                    "ℹ️ Informe ao menos uma cidade para adicionar. Ex.: `/cidades add Caucaia, CE; Maracanaú, CE`",
                    recipient=user.reply_jid,
                )
                return
            added, existing, final_list, limit_hit = self.db.add_user_locations(
                user.user_id,
                cities,
                max_cities=self.settings.max_cities_per_user,
            )
            trigger = bool(added and has_keywords)
            self.whatsapp.send_text(
                self.formatter.format_cities_updated(
                    action="add",
                    changed=added,
                    other=existing,
                    current_cities=final_list,
                    limit_hit=limit_hit,
                    trigger_search=trigger,
                ),
                recipient=user.reply_jid,
            )
            if trigger:
                self._clear_stop_for_user(user.user_id)
                self.db.set_user_active(user.user_id, True)
                self._manual_search_ts[user.user_id] = time.monotonic()
                self._trigger_user_background_cycle(user.user_id)
            return

        if action in {"remover", "remove", "del"}:
            cities = parse_cities_input(args)
            if not cities:
                self.whatsapp.send_text(
                    "ℹ️ Informe qual cidade remover. Ex.: `/cidades remover Caucaia, CE`",
                    recipient=user.reply_jid,
                )
                return
            removed, not_found, remaining = self.db.remove_user_locations(user.user_id, cities)
            if not removed and not not_found:
                self.whatsapp.send_text(
                    "ℹ️ Você precisa manter pelo menos *1 cidade* ativa. Para trocar, use `/cidades definir Nova Cidade, UF`.",
                    recipient=user.reply_jid,
                )
                return
            self.whatsapp.send_text(
                self.formatter.format_cities_updated(
                    action="remove",
                    changed=removed,
                    other=not_found,
                    current_cities=remaining,
                ),
                recipient=user.reply_jid,
            )
            return

        # `definir <cidades>` ou lista direta substitui a lista de cidades
        raw_cities = args if action in {"definir", "set"} else raw_input
        cities = parse_cities_input(raw_cities)
        if not cities:
            self.whatsapp.send_text(
                "ℹ️ Cidade(s) inválida(s). Envie ex.: `Fortaleza, CE; Caucaia, CE` ou `/cidades add Maracanaú, CE`.",
                recipient=user.reply_jid,
            )
            return
        saved, limit_hit = self.db.replace_user_locations(
            user.user_id,
            cities,
            max_cities=self.settings.max_cities_per_user,
        )
        if has_keywords:
            self._clear_stop_for_user(user.user_id)
            self.db.set_user_active(user.user_id, True)
            self.whatsapp.send_text(
                self.formatter.format_cities_updated(
                    action="replace",
                    changed=saved,
                    other=[],
                    current_cities=saved,
                    limit_hit=limit_hit,
                    trigger_search=True,
                ),
                recipient=user.reply_jid,
            )
            self._manual_search_ts[user.user_id] = time.monotonic()
            self._trigger_user_background_cycle(user.user_id)
        else:
            self.db.set_user_step(user.user_id, "onboarding_keywords")
            self.whatsapp.send_text(
                self.formatter.format_welcome_keywords_prompt(
                    locations=saved,
                    display_name=user.display_name,
                    city_just_saved=True,
                ),
                recipient=user.reply_jid,
            )

    def _handle_search_subcommand(self, user: UserProfile, rest_raw: str) -> None:
        if not rest_raw:
            criteria = self.db.get_user_criteria(user.user_id)
            if not criteria["search"]:
                self.db.set_user_step(user.user_id, "onboarding_keywords")
                self.whatsapp.send_text(
                    self.formatter.format_welcome_keywords_prompt(
                        locations=user.locations,
                        display_name=user.display_name,
                    ),
                    recipient=user.reply_jid,
                )
                return
            self.whatsapp.send_text(
                self.formatter.format_all_criteria(
                    criteria["search"],
                    criteria["required"],
                    criteria["exclude"],
                    locations=user.locations,
                    active=user.active,
                ),
                recipient=user.reply_jid,
            )
            return

        norm_rest = normalize_text(rest_raw)
        action = norm_rest.split(" ", 1)[0]
        args = rest_raw.split(" ", 1)[1].strip() if " " in rest_raw else ""

        if action in {"add", "adicionar"}:
            self._save_user_keywords_and_notify(user, args, replace=False)
        elif action in {"definir", "set"}:
            self._save_user_keywords_and_notify(user, args, replace=True)
        elif action in {"remover", "remove", "del"}:
            self._remove_user_keywords(user, args)
        elif action in {"limpar", "clear"}:
            self._clear_user_keywords(user)
        else:
            self.whatsapp.send_text(
                "ℹ️ Uso: `/palavras` ou `/add termo1, termo2`, `/definir ...`, `/remover ...`, `/limpar`.",
                recipient=user.reply_jid,
            )

    def _handle_rule_subcommand(self, user: UserProfile, rule_type: str, rest_raw: str) -> None:
        cmd_name = "/obrigatorias" if rule_type == "required" else "/descarte"

        if not rest_raw:
            current = self.db.get_user_filter_rules(user.user_id, rule_type)
            self.whatsapp.send_text(
                self.formatter.format_rule_list(rule_type, current),
                recipient=user.reply_jid,
            )
            return

        norm_rest = normalize_text(rest_raw)
        action = norm_rest.split(" ", 1)[0]
        args = rest_raw.split(" ", 1)[1].strip() if " " in rest_raw else ""

        if action in {"limpar", "clear"}:
            self.db.clear_user_filter_rules(user.user_id, rule_type)
            self.whatsapp.send_text(
                self.formatter.format_rule_updated(
                    rule_type,
                    action="clear",
                    changed=[],
                    other=[],
                    current_terms=[],
                ),
                recipient=user.reply_jid,
            )
            return

        if action in {"add", "adicionar"}:
            terms = parse_keywords_input(args)
            if not terms:
                self.whatsapp.send_text(
                    f"ℹ️ Informe os termos. Ex.: `{cmd_name} add Python, SQL`",
                    recipient=user.reply_jid,
                )
                return
            added, existing = self.db.add_user_filter_rules(user.user_id, rule_type, terms)
            current = self.db.get_user_filter_rules(user.user_id, rule_type)
            self.whatsapp.send_text(
                self.formatter.format_rule_updated(
                    rule_type,
                    action="add",
                    changed=added,
                    other=existing,
                    current_terms=current,
                ),
                recipient=user.reply_jid,
            )
            return

        if action in {"definir", "set"}:
            terms = parse_keywords_input(args)
            if not terms:
                self.whatsapp.send_text(
                    f"ℹ️ Informe os termos separados por vírgula ou use `{cmd_name} limpar`.",
                    recipient=user.reply_jid,
                )
                return
            saved = self.db.replace_user_filter_rules(user.user_id, rule_type, terms)
            self.whatsapp.send_text(
                self.formatter.format_rule_updated(
                    rule_type,
                    action="replace",
                    changed=saved,
                    other=[],
                    current_terms=saved,
                ),
                recipient=user.reply_jid,
            )
            return

        if action in {"remover", "remove", "del"}:
            terms = parse_keywords_input(args)
            if not terms:
                self.whatsapp.send_text(
                    f"ℹ️ Informe o que remover. Ex.: `{cmd_name} remover sênior`",
                    recipient=user.reply_jid,
                )
                return
            removed, not_found = self.db.remove_user_filter_rules(user.user_id, rule_type, terms)
            current = self.db.get_user_filter_rules(user.user_id, rule_type)
            self.whatsapp.send_text(
                self.formatter.format_rule_updated(
                    rule_type,
                    action="remove",
                    changed=removed,
                    other=not_found,
                    current_terms=current,
                ),
                recipient=user.reply_jid,
            )
            return

        # Atalho sem subcomando: adiciona diretamente
        terms = parse_keywords_input(rest_raw)
        if not terms:
            self.whatsapp.send_text(
                f"ℹ️ Uso: `{cmd_name}`, `{cmd_name} add ...`, `{cmd_name} definir ...`, `{cmd_name} remover ...` ou `{cmd_name} limpar`.",
                recipient=user.reply_jid,
            )
            return
        added, existing = self.db.add_user_filter_rules(user.user_id, rule_type, terms)
        current = self.db.get_user_filter_rules(user.user_id, rule_type)
        self.whatsapp.send_text(
            self.formatter.format_rule_updated(
                rule_type,
                action="add",
                changed=added,
                other=existing,
                current_terms=current,
            ),
            recipient=user.reply_jid,
        )

    def _remove_user_keywords(self, user: UserProfile, raw_terms: str) -> None:
        terms = parse_keywords_input(raw_terms)
        if not terms:
            self.whatsapp.send_text(
                "ℹ️ Informe ao menos uma palavra-chave. Ex.: `/remover Suporte TI`",
                recipient=user.reply_jid,
            )
            return
        removed, not_found = self.db.remove_user_keywords(user.user_id, terms)
        remaining = self.db.get_user_keywords(user.user_id)
        if not remaining:
            self.db.set_user_step(user.user_id, "onboarding_keywords")
        self.whatsapp.send_text(
            self.formatter.format_keywords_removed(removed, not_found, remaining),
            recipient=user.reply_jid,
        )

    def _clear_user_keywords(self, user: UserProfile) -> None:
        count = self.db.clear_user_keywords(user.user_id)
        self.db.set_user_step(user.user_id, "onboarding_keywords")
        self.whatsapp.send_text(
            f"🗑️ *{count} palavra(s)-chave removida(s).*\n\n"
            + self.formatter.format_welcome_keywords_prompt(
                locations=user.locations,
                display_name=user.display_name,
            ),
            recipient=user.reply_jid,
        )

    def _save_user_keywords_and_notify(
        self,
        user: UserProfile,
        raw_terms: str,
        *,
        replace: bool,
    ) -> None:
        terms = parse_keywords_input(raw_terms)
        if not terms:
            self.whatsapp.send_text(
                "ℹ️ Não encontrei palavras-chave válidas. Envie separadas por vírgula, por exemplo:\n"
                "`Auxiliar Administrativo, Suporte TI, Analista de Dados`",
                recipient=user.reply_jid,
            )
            return

        if replace:
            all_keywords, limit_hit = self.db.replace_user_keywords(
                user.user_id,
                terms,
                max_keywords=self.settings.max_keywords_per_user,
            )
            added = all_keywords
            existing: list[str] = []
        else:
            added, existing, limit_hit = self.db.add_user_keywords(
                user.user_id,
                terms,
                max_keywords=self.settings.max_keywords_per_user,
            )
            all_keywords = self.db.get_user_keywords(user.user_id)

        self._clear_stop_for_user(user.user_id)
        self.db.set_user_step(user.user_id, "")
        self.db.set_user_active(user.user_id, True)
        logger.info("Palavras-chave salvas para user={}: {}", user.user_id, all_keywords)
        self.whatsapp.send_text(
            self.formatter.format_keywords_saved(
                added=added,
                existing=existing,
                all_keywords=all_keywords,
                location=user.locations_display,
                replaced=replace,
                limit_hit=limit_hit,
            ),
            recipient=user.reply_jid,
        )
        self._manual_search_ts[user.user_id] = time.monotonic()
        self._trigger_user_background_cycle(user.user_id)

    def _trigger_user_background_cycle(self, user_id: str, *, dry_run: bool = False) -> None:
        threading.Thread(
            target=self.run_user_cycle,
            args=(user_id,),
            kwargs={"dry_run": dry_run},
            name=f"user-cycle-{user_id[-6:]}",
            daemon=True,
        ).start()

    # ------------------------------------------------------------------
    # Ciclo escalonável multiusuário (Scrape Once, Fan-Out per User)
    # ------------------------------------------------------------------
    def run_user_cycle(self, user_id: str, *, dry_run: bool = False) -> None:
        """Executa uma busca direcionada apenas para um usuário específico."""
        with self._cycle_lock:
            user = self.db.get_user(user_id)
            if user is None or not user.active:
                return
            self._run_for_users([user], dry_run=dry_run, label=f"usuário {user.user_id}")

    def run_cycle(self, *, dry_run: bool = False) -> None:
        """Executa o ciclo agendado para todos os usuários ativos com coleta compartilhada."""
        if not self._cycle_lock.acquire(blocking=False):
            logger.warning("Outro ciclo de coleta já está em andamento; pulando execução sobreposta.")
            return
        try:
            users = self.db.list_active_users()
            if not users:
                logger.info("Nenhum usuário ativo cadastrado ainda. Aguardando novas pessoas no WhatsApp...")
                return
            self._run_for_users(users, dry_run=dry_run, label=f"{len(users)} usuário(s)")
        finally:
            self._cycle_lock.release()

    def _run_for_users(
        self,
        users: list[UserProfile],
        *,
        dry_run: bool,
        label: str,
    ) -> None:
        # 1. Carrega critérios de todos os usuários e agrupa consultas únicas (location, term)
        user_bundles: list[tuple[UserProfile, dict[str, list[str]]]] = []
        unique_queries: list[tuple[str, str]] = []

        for user in users:
            criteria = self.db.get_user_criteria(user.user_id)
            if not criteria["search"]:
                continue
            user_bundles.append((user, criteria))
            for city in user.locations:
                for term in criteria["search"]:
                    unique_queries.append((city, term))

        if not user_bundles:
            logger.info("Usuários ativos ainda sem palavras-chave definidas.")
            return

        run_id = self.db.start_run()
        total_scraped = 0
        total_approved = 0
        total_new = 0
        total_sent = 0
        total_failed = 0

        try:
            with self._state_lock:
                for user, _ in user_bundles:
                    self._active_search_users.add(user.user_id)

            logger.info(
                "=== Iniciando ciclo #{} ({}) | usuários_com_termos={} | consultas_brutas={} ===",
                run_id,
                label,
                len(user_bundles),
                len(unique_queries),
            )

            # 2. Coleta compartilhada: cada par único (cidade, palavra-chave) é raspado UMA única vez!
            query_results = self.scraper.scrape_batch_queries(unique_queries)
            total_scraped = sum(len(jobs) for jobs in query_results.values())

            if total_scraped == 0:
                self.db.finish_run(
                    run_id,
                    total_scraped=0,
                    total_approved=0,
                    total_new=0,
                    total_sent=0,
                    total_failed=0,
                    status="completed",
                    details="Nenhuma vaga coletada.",
                )
                return

            if not dry_run:
                connected, state_info = self.whatsapp.check_connection()
                if not connected:
                    logger.warning(
                        "Instância '{}' na Evolution API não reportou 'open' (estado: {}).",
                        self.settings.evolution_instance,
                        state_info,
                    )

            # 3. Fan-out: filtra, deduplica e envia individualmente para cada usuário
            for user, criteria in user_bundles:
                if self._is_user_stopped(user.user_id):
                    logger.info(
                        "Envio cancelado para user={} por solicitação (/parar).",
                        user.user_id,
                    )
                    continue
                user_raw_jobs: list[JobListing] = []
                seen_raw: set[str] = set()
                for city in user.locations:
                    loc_norm = normalize_text(city)
                    for term in criteria["search"]:
                        key = (loc_norm, normalize_text(term))
                        for job in query_results.get(key, []):
                            if job.dedup_key not in seen_raw:
                                seen_raw.add(job.dedup_key)
                                user_raw_jobs.append(job)

                if not user_raw_jobs:
                    continue

                approved_items, _ = self.job_filter.filter_jobs(
                    user_raw_jobs,
                    tracked_keywords=criteria["search"],
                    required_keywords=criteria["required"],
                    exclude_keywords=criteria["exclude"],
                )
                total_approved += len(approved_items)
                if not approved_items:
                    continue

                # Deduplicação 4 camadas individual do usuário (1 consulta no banco)
                snapshot = self.db.get_user_sent_snapshot(user.user_id)
                new_items: list[tuple[JobListing, FilterResult]] = []
                for job, result in approved_items:
                    if snapshot.is_duplicate(job):
                        continue
                    snapshot.remember(job)
                    new_items.append((job, result))

                total_new += len(new_items)
                if not new_items:
                    continue

                cap = self.settings.max_alerts_per_user_per_run
                to_dispatch = new_items[:cap]
                logger.info(
                    "Usuário {} ({}): aprovadas={} | novas={} | enviando={}",
                    user.user_id,
                    user.display_name or "-",
                    len(approved_items),
                    len(new_items),
                    len(to_dispatch),
                )

                if dry_run:
                    for idx, (job, result) in enumerate(to_dispatch, start=1):
                        logger.info(
                            "[DRY-RUN][user={}] #{}: [{}] {} @ {}",
                            user.user_id,
                            idx,
                            job.site,
                            job.title,
                            job.company,
                        )
                    continue

                if self.settings.whatsapp_batch_mode:
                    u_sent, u_failed = self._dispatch_batch_for_user(user, to_dispatch)
                else:
                    u_sent, u_failed = self._dispatch_individual_for_user(user, to_dispatch)
                total_sent += u_sent
                total_failed += u_failed

            self.db.cleanup_old_records(self.settings.db_retention_days)
            self.db.finish_run(
                run_id,
                total_scraped=total_scraped,
                total_approved=total_approved,
                total_new=total_new,
                total_sent=total_sent,
                total_failed=total_failed,
                status="dry_run" if dry_run else ("completed" if total_failed == 0 else "partial_failure"),
            )
            logger.success(
                "=== Ciclo #{} finalizado | coletadas={} | aprovadas={} | novas={} | enviadas={} | falhas={} ===",
                run_id,
                total_scraped,
                total_approved,
                total_new,
                total_sent,
                total_failed,
            )

        except Exception as exc:
            logger.exception("Erro inesperado durante o ciclo #{}: {}", run_id, exc)
            self.db.finish_run(
                run_id,
                total_scraped=total_scraped,
                total_approved=total_approved,
                total_new=total_new,
                total_sent=total_sent,
                total_failed=total_failed,
                status="error",
                details=str(exc)[:500],
            )
        finally:
            with self._state_lock:
                for user, _ in user_bundles:
                    self._active_search_users.discard(user.user_id)
                    # Limpa o cancelamento pontual de `/parar` para que a próxima rodada (60 min) funcione normalmente
                    self._cancelled_users.discard(user.user_id)

    def _dispatch_individual_for_user(
        self,
        user: UserProfile,
        items: list[tuple[JobListing, FilterResult]],
    ) -> tuple[int, int]:
        sent = 0
        failed = 0
        for index, (job, result) in enumerate(items):
            if self._is_user_stopped(user.user_id):
                logger.info(
                    "Disparo individual interrompido para user={} após {} alerta(s) (/parar).",
                    user.user_id,
                    sent,
                )
                break
            if index > 0:
                self.whatsapp.wait_anti_ban_delay()
                if self._is_user_stopped(user.user_id):
                    logger.info(
                        "Disparo individual interrompido para user={} após {} alerta(s) (/parar).",
                        user.user_id,
                        sent,
                    )
                    break

            message = self.formatter.format_job_alert(job, result)
            ok, error = self.whatsapp.send_text(message, recipient=user.reply_jid, delay_ms=1200)
            if ok:
                self.db.record_user_job(user.user_id, job, result, status="sent")
                sent += 1
            else:
                self.db.record_user_job(
                    user.user_id,
                    job,
                    result,
                    status="failed",
                    error_message=error,
                )
                failed += 1
                logger.error("Falha ao enviar para user={} ({}): {}", user.user_id, job.title, error)
        return sent, failed

    def _dispatch_batch_for_user(
        self,
        user: UserProfile,
        items: list[tuple[JobListing, FilterResult]],
    ) -> tuple[int, int]:
        chunks = self.formatter.format_batch_alerts(items)
        sent = 0
        failed = 0
        for idx, (message, chunk_items) in enumerate(chunks):
            if self._is_user_stopped(user.user_id):
                logger.info("Disparo em lote interrompido para user={} (/parar).", user.user_id)
                break
            if idx > 0:
                self.whatsapp.wait_anti_ban_delay()
                if self._is_user_stopped(user.user_id):
                    logger.info("Disparo em lote interrompido para user={} (/parar).", user.user_id)
                    break
            ok, error = self.whatsapp.send_text(message, recipient=user.reply_jid, delay_ms=1200)
            if ok:
                for job, result in chunk_items:
                    self.db.record_user_job(user.user_id, job, result, status="sent")
                sent += len(chunk_items)
            else:
                for job, result in chunk_items:
                    self.db.record_user_job(
                        user.user_id,
                        job,
                        result,
                        status="failed",
                        error_message=error,
                    )
                failed += len(chunk_items)
                logger.error("Falha no lote #{} para user={}: {}", idx + 1, user.user_id, error)
        return sent, failed

    def close(self) -> None:
        """Libera recursos abertos (webhook, banco e cliente HTTP)."""
        if self.webhook_server is not None:
            self.webhook_server.stop()
        self.db.close()
        self.whatsapp.close()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Job Alert Bot Multi-Usuário — Monitor de vagas com alertas no WhatsApp.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Executa apenas um ciclo de monitoramento e encerra.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Executa coleta e filtros sem enviar mensagens nem gravar envios.",
    )
    return parser.parse_args()


def main() -> int:
    """Função principal de inicialização do serviço."""
    args = _parse_args()

    try:
        settings = load_settings()
    except ValidationError as exc:
        print("Erro na validação das configurações (.env):", file=sys.stderr)
        print(exc, file=sys.stderr)
        return 1

    setup_logging(settings)

    bot = JobAlertBot(settings)
    bot.initialize()

    if args.once:
        try:
            bot.run_cycle(dry_run=args.dry_run)
            return 0
        finally:
            bot.close()

    bot.start_webhook()

    if settings.run_on_startup:
        threading.Thread(
            target=bot.run_cycle,
            kwargs={"dry_run": args.dry_run},
            name="startup-cycle",
            daemon=True,
        ).start()

    try:
        tz = ZoneInfo(settings.timezone)
    except Exception:
        logger.warning("Timezone '{}' inválido; utilizando UTC.", settings.timezone)
        tz = ZoneInfo("UTC")

    scheduler = BlockingScheduler(timezone=tz)
    trigger = IntervalTrigger(
        minutes=settings.scrape_interval_minutes,
        jitter=settings.scrape_jitter_seconds,
        timezone=tz,
    )
    scheduler.add_job(
        bot.run_cycle,
        trigger=trigger,
        kwargs={"dry_run": args.dry_run},
        id="job_monitor_cycle",
        name="Ciclo multiusuário de monitoramento de vagas",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=300,
    )

    def _handle_shutdown(signum: int, _frame: FrameType | None) -> None:
        logger.warning("Sinal {} recebido. Encerrando agendador com segurança...", signum)
        if scheduler.running:
            scheduler.shutdown(wait=False)

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    logger.info(
        "Agendador multiusuário iniciado | intervalo={} min | jitter=±{}s | timezone={}",
        settings.scrape_interval_minutes,
        settings.scrape_jitter_seconds,
        tz,
    )

    try:
        scheduler.start()
    except (KeyboardInterrupt, SystemExit):
        logger.info("Encerramento solicitado pelo usuário.")
    finally:
        bot.close()
        logger.info("Job Alert Bot finalizado.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

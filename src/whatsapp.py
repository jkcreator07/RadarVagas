"""Cliente HTTP e servidor webhook leve para integração bidirecional com a Evolution API."""

from __future__ import annotations

import json
import random
import re
import threading
import time
from collections import deque
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable

import httpx
from loguru import logger

from src.config import Settings

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({408, 425, 429, 500, 502, 503, 504})

# Prefixos usados nas mensagens emitidas pelo próprio bot (proteção extra contra eco em chat próprio)
BOT_MESSAGE_PREFIXES: tuple[str, ...] = (
    "🚨",
    "🤖",
    "👋",
    "✅",
    "📋",
    "🗑️",
    "ℹ️",
    "🔎",
    "⚙️",
    "🔒",
    "🚫",
    "❌",
    "⏸️",
    "▶️",
    "⏹️",
    "📊",
    "📍",
    "🛡️",
    "👥",
)


def normalize_recipient(recipient: str) -> str:
    """Normaliza número individual ou preserva JID de grupo/contato do WhatsApp."""
    cleaned = recipient.strip()
    if "@" in cleaned:
        return cleaned
    digits = re.sub(r"\D+", "", cleaned)
    if not digits:
        raise ValueError(f"Destinatário WhatsApp inválido: {recipient!r}")
    return digits


def is_ignored_jid(remote_jid: str, *, allow_groups: bool = False) -> bool:
    """Ignora status, canais/newsletters e (por padrão) grupos do WhatsApp."""
    jid = (remote_jid or "").strip().lower()
    if not jid:
        return True
    if jid == "status@broadcast" or jid.endswith("@broadcast") or jid.endswith("@newsletter"):
        return True
    if jid.endswith("@g.us") and not allow_groups:
        return True
    return False


def canonical_user_id(remote_jid: str) -> str:
    """Gera identificador estável por usuário (normalizando o 9º dígito BR para evitar contas duplicadas)."""
    jid = (remote_jid or "").strip().lower()
    if jid.endswith("@g.us") or jid.endswith("@lid"):
        return jid
    digits = re.sub(r"\D+", "", jid.split("@", 1)[0])
    if not digits:
        return jid
    # Normaliza telefones brasileiros (55 + DDD + 8/9 dígitos) para chave única de 12 dígitos (DDI+DDD+8 últimos)
    if digits.startswith("55") and len(digits) == 13 and digits[4] == "9":
        return digits[:4] + digits[5:]
    return digits


def is_authorized_sender(remote_jid: str, configured_recipient: str) -> bool:
    """Verifica se a mensagem veio do número ou grupo autorizado (com tolerância ao 9º dígito BR)."""
    jid = (remote_jid or "").strip().lower()
    target = normalize_recipient(configured_recipient).lower()
    if not jid or not target:
        return False

    # Grupo WhatsApp (@g.us) exige correspondência exata do JID
    if target.endswith("@g.us") or jid.endswith("@g.us"):
        return jid == target

    jid_digits = re.sub(r"\D+", "", jid.split("@", 1)[0])
    target_digits = re.sub(r"\D+", "", target.split("@", 1)[0])
    if not jid_digits or not target_digits:
        return False
    if jid_digits == target_digits:
        return True

    # Números brasileiros (DDI 55 + DDD + 8 ou 9 dígitos): compara DDI+DDD e os 8 últimos dígitos
    if (
        jid_digits.startswith("55")
        and target_digits.startswith("55")
        and len(jid_digits) in {12, 13}
        and len(target_digits) in {12, 13}
    ):
        return jid_digits[:4] == target_digits[:4] and jid_digits[-8:] == target_digits[-8:]

    return False


@dataclass(slots=True)
class IncomingMessage:
    """Mensagem de texto recebida via webhook da Evolution API."""

    message_id: str
    remote_jid: str
    text: str
    from_me: bool
    push_name: str = ""


def _extract_text_from_message_obj(message_obj: dict[str, Any]) -> str:
    """Extrai texto de payloads simples, estendidos ou efêmeros do WhatsApp/Baileys."""
    if not isinstance(message_obj, dict):
        return ""

    if isinstance(message_obj.get("conversation"), str):
        return message_obj["conversation"].strip()

    ext = message_obj.get("extendedTextMessage")
    if isinstance(ext, dict) and isinstance(ext.get("text"), str):
        return ext["text"].strip()

    ephemeral = message_obj.get("ephemeralMessage")
    if isinstance(ephemeral, dict):
        inner = ephemeral.get("message")
        if isinstance(inner, dict):
            return _extract_text_from_message_obj(inner)

    view_once = message_obj.get("viewOnceMessage")
    if isinstance(view_once, dict):
        inner = view_once.get("message")
        if isinstance(inner, dict):
            return _extract_text_from_message_obj(inner)

    return ""


def parse_webhook_payload(payload: dict[str, Any]) -> IncomingMessage | None:
    """Converte o JSON do evento MESSAGES_UPSERT da Evolution API em `IncomingMessage`."""
    event = str(payload.get("event") or "").strip().lower().replace("_", ".")
    if event != "messages.upsert":
        return None

    data = payload.get("data")
    if isinstance(data, list) and data:
        data = data[0]
    if not isinstance(data, dict):
        return None

    key = data.get("key")
    if not isinstance(key, dict):
        return None

    remote_jid = str(key.get("remoteJid") or "").strip()
    message_id = str(key.get("id") or "").strip()
    from_me = bool(key.get("fromMe", False))

    message_obj = data.get("message")
    if not isinstance(message_obj, dict):
        return None

    text = _extract_text_from_message_obj(message_obj)
    if not text or not remote_jid:
        return None

    return IncomingMessage(
        message_id=message_id,
        remote_jid=remote_jid,
        text=text,
        from_me=from_me,
        push_name=str(data.get("pushName") or ""),
    )


class WhatsAppClient:
    """Cliente REST síncrono (httpx) para disparo de mensagens e webhook na Evolution API v2."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.base_url = settings.evolution_api_url.rstrip("/")
        self.instance = settings.evolution_instance
        self.default_recipient = (
            normalize_recipient(settings.whatsapp_recipient)
            if settings.whatsapp_recipient
            else None
        )
        self._send_lock = threading.Lock()
        self._sent_ids_lock = threading.Lock()
        self._sent_ids_order: deque[str] = deque(maxlen=1000)
        self._sent_ids_set: set[str] = set()
        self._client = httpx.Client(
            base_url=self.base_url,
            headers={
                "apikey": settings.evolution_api_key,
                "Content-Type": "application/json",
            },
            timeout=httpx.Timeout(settings.whatsapp_timeout_seconds),
        )

    def __enter__(self) -> "WhatsAppClient":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def close(self) -> None:
        """Encerra o pool de conexões HTTP."""
        self._client.close()

    def was_sent_by_bot(self, message_id: str, text: str, from_me: bool) -> bool:
        """Identifica se uma mensagem recebida no webhook foi disparada pelo próprio bot."""
        if message_id:
            with self._sent_ids_lock:
                if message_id in self._sent_ids_set:
                    return True
        if from_me and text.lstrip().startswith(BOT_MESSAGE_PREFIXES):
            return True
        return False

    def _remember_sent_id(self, message_id: str | None) -> None:
        if not message_id:
            return
        with self._sent_ids_lock:
            if len(self._sent_ids_order) == self._sent_ids_order.maxlen:
                oldest = self._sent_ids_order.popleft()
                self._sent_ids_set.discard(oldest)
            self._sent_ids_order.append(message_id)
            self._sent_ids_set.add(message_id)

    def check_connection(self) -> tuple[bool, str]:
        """Consulta o estado da instância na Evolution API."""
        endpoint = f"/instance/connectionState/{self.instance}"
        try:
            response = self._client.get(endpoint)
            if response.status_code != 200:
                return False, f"HTTP {response.status_code}: {response.text[:200]}"
            payload = response.json()
            state = (
                payload.get("instance", {}).get("state")
                or payload.get("state")
                or "unknown"
            )
            return str(state).lower() == "open", str(state)
        except Exception as exc:
            return False, str(exc)

    def configure_webhook(self, webhook_url: str) -> bool:
        """Registra o webhook de entrada (MESSAGES_UPSERT) na instância da Evolution API."""
        endpoint = f"/webhook/set/{self.instance}"
        # Evolution API v2.2+ usa objeto aninhado `webhook`, versões v2.0/v2.1 usam raiz plana
        payload_variants = [
            {
                "webhook": {
                    "enabled": True,
                    "url": webhook_url,
                    "webhookByEvents": False,
                    "webhookBase64": False,
                    "events": ["MESSAGES_UPSERT"],
                }
            },
            {
                "enabled": True,
                "url": webhook_url,
                "webhook_by_events": False,
                "webhook_base64": False,
                "events": ["MESSAGES_UPSERT"],
            },
        ]

        for payload in payload_variants:
            try:
                response = self._client.post(endpoint, json=payload)
                if 200 <= response.status_code < 300:
                    logger.info(
                        "Webhook configurado na Evolution API para instância '{}' -> {}",
                        self.instance,
                        webhook_url,
                    )
                    return True
            except httpx.RequestError as exc:
                logger.warning("Não foi possível registrar webhook na Evolution API: {}", exc)
                return False

        logger.debug(
            "Registro automático de webhook por instância não retornou 2xx "
            "(se WEBHOOK_GLOBAL_ENABLED=true estiver ativo no docker-compose, os eventos chegarão normalmente)."
        )
        return False

    def send_text(
        self,
        message: str,
        recipient: str | None = None,
        *,
        delay_ms: int = 300,
    ) -> tuple[bool, str | None]:
        """Envia uma mensagem de texto via `POST /message/sendText/{instance}` com retry."""
        raw_target = recipient or self.default_recipient
        if not raw_target:
            return False, "Nenhum destinatário informado para envio."
        target = normalize_recipient(raw_target)
        endpoint = f"/message/sendText/{self.instance}"
        payload = {
            "number": target,
            "text": message,
            "delay": max(0, int(delay_ms)),
            "linkPreview": self.settings.whatsapp_link_preview,
        }

        last_error: str | None = None
        for attempt in range(1, self.settings.whatsapp_max_retries + 1):
            try:
                with self._send_lock:
                    response = self._client.post(endpoint, json=payload)
                if 200 <= response.status_code < 300:
                    try:
                        resp_json = response.json()
                        msg_id = (
                            resp_json.get("key", {}).get("id")
                            if isinstance(resp_json, dict)
                            else None
                        )
                        self._remember_sent_id(str(msg_id) if msg_id else None)
                    except Exception:
                        pass
                    logger.debug(
                        "Mensagem enviada com sucesso para '{}' via instância '{}'.",
                        target,
                        self.instance,
                    )
                    return True, None

                error_detail = f"HTTP {response.status_code}: {response.text[:300]}"
                last_error = error_detail

                if response.status_code not in RETRYABLE_STATUS_CODES:
                    logger.error(
                        "Erro definitivo da Evolution API ao enviar para '{}': {}",
                        target,
                        error_detail,
                    )
                    return False, error_detail

                logger.warning(
                    "Evolution API retornou erro transitório (tentativa {}/{}): {}",
                    attempt,
                    self.settings.whatsapp_max_retries,
                    error_detail,
                )
            except httpx.RequestError as exc:
                last_error = f"Erro de rede: {exc}"
                logger.warning(
                    "Falha de comunicação com Evolution API (tentativa {}/{}): {}",
                    attempt,
                    self.settings.whatsapp_max_retries,
                    exc,
                )

            if attempt < self.settings.whatsapp_max_retries:
                backoff = (2 ** (attempt - 1)) * 2.0 + random.uniform(0.3, 1.2)
                time.sleep(backoff)

        logger.error(
            "Falha ao enviar mensagem após {} tentativas: {}",
            self.settings.whatsapp_max_retries,
            last_error,
        )
        return False, last_error

    def wait_anti_ban_delay(self) -> None:
        """Pausa controlada entre disparos consecutivos para evitar bloqueios no WhatsApp."""
        base = self.settings.whatsapp_send_delay_seconds
        delay = base + random.uniform(0.2, 1.0)
        time.sleep(delay)


class WhatsAppWebhookServer:
    """Servidor HTTP nativo e leve para receber eventos MESSAGES_UPSERT da Evolution API."""

    def __init__(
        self,
        host: str,
        port: int,
        on_message: Callable[[IncomingMessage], None],
    ) -> None:
        self.host = host
        self.port = port
        self._on_message = on_message
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        """Inicia o servidor HTTP em uma thread daemon."""
        on_message = self._on_message

        class _WebhookHandler(BaseHTTPRequestHandler):
            def do_HEAD(self) -> None:  # noqa: N802
                if self.path.rstrip("/") in {"", "/health"}:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                else:
                    self.send_response(404)
                    self.end_headers()

            def do_GET(self) -> None:  # noqa: N802
                if self.path.rstrip("/") in {"", "/health"}:
                    self._send_json(200, {"status": "ok"})
                else:
                    self._send_json(404, {"error": "not_found"})

            def do_POST(self) -> None:  # noqa: N802
                path = self.path.split("?", 1)[0].rstrip("/")
                if path not in {"/webhook", "/webhook/messages-upsert"}:
                    self._send_json(404, {"error": "not_found"})
                    return

                content_length = int(self.headers.get("Content-Length", "0") or 0)
                if content_length <= 0 or content_length > 2_000_000:
                    self._send_json(400, {"error": "invalid_payload_size"})
                    return

                raw_body = self.rfile.read(content_length)
                try:
                    payload = json.loads(raw_body.decode("utf-8"))
                except Exception:
                    self._send_json(400, {"error": "invalid_json"})
                    return

                self._send_json(200, {"received": True})

                if isinstance(payload, dict):
                    incoming = parse_webhook_payload(payload)
                    if incoming is not None:
                        threading.Thread(
                            target=on_message,
                            args=(incoming,),
                            daemon=True,
                        ).start()

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                # Suprime logs verbosos padrão do BaseHTTPRequestHandler
                return

            def _send_json(self, status_code: int, body: dict[str, Any]) -> None:
                encoded = json.dumps(body).encode("utf-8")
                self.send_response(status_code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        self._server = ThreadingHTTPServer((self.host, self.port), _WebhookHandler)
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            name="whatsapp-webhook-server",
            daemon=True,
        )
        self._thread.start()
        logger.info("Servidor webhook escutando em http://{}:{}/webhook", self.host, self.port)

    def stop(self) -> None:
        """Encerra o servidor HTTP com segurança."""
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
            logger.info("Servidor webhook encerrado.")

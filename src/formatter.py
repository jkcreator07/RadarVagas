"""Formatação rica de alertas e diálogos multiusuário em Markdown do WhatsApp."""

from __future__ import annotations

import html
import re
from datetime import datetime

from src.config import Settings
from src.filter import FilterResult, WorkModel
from src.scraper import JobListing

MAX_WHATSAPP_CHARS = 3800

SITE_BADGES: dict[str, str] = {
    "linkedin": "💼 LinkedIn",
    "indeed": "🔵 Indeed",
    "glassdoor": "🟢 Glassdoor",
    "google": "🔍 Google Jobs",
}

WORK_MODEL_BADGES: dict[WorkModel, str] = {
    WorkModel.REMOTE: "🏠 Remoto",
    WorkModel.HYBRID: "🔄 Híbrido",
    WorkModel.ONSITE: "🏢 Presencial",
    WorkModel.UNKNOWN: "📍 Modelo não informado",
}

JOB_TYPE_LABELS: dict[str, str] = {
    "fulltime": "Tempo integral",
    "full_time": "Tempo integral",
    "parttime": "Meio período",
    "part_time": "Meio período",
    "contract": "Contrato / PJ",
    "internship": "Estágio",
    "temporary": "Temporário",
}


def _sanitize_inline(text: str) -> str:
    """Limpa caracteres que podem quebrar a formatação Markdown do WhatsApp."""
    cleaned = html.unescape(text or "")
    cleaned = re.sub(r"[\r\n\t]+", " ", cleaned)
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
    return cleaned.replace("*", "∗").replace("_", " ").replace("~", "-").replace("`", "'")


def _clean_description_snippet(description: str, max_chars: int) -> str:
    """Remove tags HTML/Markdown da descrição e produz um resumo legível."""
    if not description:
        return ""
    text = html.unescape(description)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"[#*_`~>|]+", " ", text)
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) <= max_chars:
        return text
    truncated = text[:max_chars].rsplit(" ", 1)[0].rstrip(".,;:-")
    return f"{truncated}..."


def _format_date_br(date_str: str | None) -> str | None:
    if not date_str:
        return None
    try:
        dt = datetime.strptime(date_str[:10], "%Y-%m-%d")
        return dt.strftime("%d/%m/%Y")
    except ValueError:
        return date_str


class MessageFormatter:
    """Constrói mensagens estruturadas em Markdown do WhatsApp."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def format_job_alert(self, job: JobListing, filter_result: FilterResult) -> str:
        """Formata um alerta individual rico para envio no WhatsApp."""
        site_badge = SITE_BADGES.get(job.site.lower(), f"🌐 {job.site.title()}")
        model_badge = WORK_MODEL_BADGES.get(filter_result.work_model, "📍 Não informado")

        title = _sanitize_inline(job.title)
        company = _sanitize_inline(job.company)
        location = _sanitize_inline(job.location)

        lines: list[str] = [
            f"🚨 *NOVA VAGA ENCONTRADA* | {site_badge}",
            "",
            f"📌 *{title}*",
            f"🏢 *Empresa:* {company}",
            f"📍 *Local:* {location}",
            f"💻 *Modelo:* {model_badge}",
        ]

        if job.salary_display:
            lines.append(f"💰 *Salário:* {_sanitize_inline(job.salary_display)}")

        if job.job_type:
            job_type_label = JOB_TYPE_LABELS.get(job.job_type.lower(), _sanitize_inline(job.job_type))
            lines.append(f"📄 *Contrato:* {job_type_label}")

        formatted_date = _format_date_br(job.date_posted)
        if formatted_date:
            lines.append(f"📅 *Publicada em:* {formatted_date}")

        if filter_result.matched_keywords:
            tags = " ".join(f"`{kw}`" for kw in filter_result.matched_keywords[:6])
            lines.append(f"🏷️ *Match:* {tags}")

        if self.settings.include_description_snippet and job.description:
            snippet = _clean_description_snippet(
                job.description,
                max_chars=self.settings.description_snippet_max_chars,
            )
            if snippet:
                lines.extend(["", f"📝 _{snippet}_"])

        lines.extend(["", f"🔗 *Candidatar-se:*\n{job.best_url}"])

        return "\n".join(lines)

    def format_batch_alerts(
        self,
        items: list[tuple[JobListing, FilterResult]],
    ) -> list[tuple[str, list[tuple[JobListing, FilterResult]]]]:
        """Agrupa múltiplas vagas em blocos respeitando o limite do WhatsApp."""
        if not items:
            return []

        header = f"🚨 *RESUMO DE NOVAS VAGAS ({len(items)})*\n"
        blocks: list[tuple[str, tuple[JobListing, FilterResult]]] = []

        for idx, item in enumerate(items, start=1):
            job, result = item
            site_badge = SITE_BADGES.get(job.site.lower(), job.site.title())
            model_badge = WORK_MODEL_BADGES.get(result.work_model, "")
            parts = [
                f"*{idx}. {_sanitize_inline(job.title)}*",
                f"🏢 {_sanitize_inline(job.company)} | 📍 {_sanitize_inline(job.location)}",
                f"{site_badge} | {model_badge}",
            ]
            if job.salary_display:
                parts.append(f"💰 {_sanitize_inline(job.salary_display)}")
            if result.matched_keywords:
                parts.append("🏷️ " + ", ".join(result.matched_keywords[:5]))
            parts.append(f"🔗 {job.best_url}")
            blocks.append(("\n".join(parts), item))

        chunks: list[tuple[str, list[tuple[JobListing, FilterResult]]]] = []
        current_text = header
        current_items: list[tuple[JobListing, FilterResult]] = []
        separator = "\n\n────────────────────\n\n"

        for block_text, item in blocks:
            candidate = (
                f"{current_text}\n{block_text}"
                if not current_items
                else f"{current_text}{separator}{block_text}"
            )
            if len(candidate) > MAX_WHATSAPP_CHARS and current_items:
                chunks.append((current_text.strip(), current_items))
                current_text = f"🚨 *RESUMO DE NOVAS VAGAS (cont.)*\n\n{block_text}"
                current_items = [item]
            else:
                current_text = candidate
                current_items.append(item)

        if current_items:
            chunks.append((current_text.strip(), current_items))

        return chunks

    def format_welcome_city_prompt(self, *, display_name: str = "") -> str:
        """Passo 1 do onboarding: dá boas-vindas e pede 1 ou mais cidades."""
        greeting = f"👋 *Olá, {_sanitize_inline(display_name)}!*" if display_name.strip() else "👋 *Olá!*"
        sites_fmt = ", ".join(SITE_BADGES.get(s, s.title()) for s in self.settings.sites)
        return "\n".join(
            [
                f"{greeting} Sou o *Bot Monitor de Vagas*.",
                "",
                "Eu pesquiso novas vagas automaticamente e te envio aqui no WhatsApp (sem repetir vagas já enviadas!).",
                "",
                f"📍 *Passo 1 de 2 — Em qual(is) cidade(s) você quer procurar vagas?* _(até {self.settings.max_cities_per_user})_",
                "Você pode enviar uma cidade ou várias separadas por `;` (ou vírgula). Exemplos:",
                "• `Fortaleza, CE`",
                "• `Fortaleza, CE; Caucaia, CE; Maracanaú, CE`",
                "• `Brasil` *(para buscar no país todo)*",
                "",
                f"💻 *Modelos:* {self._format_allowed_models()}",
                f"🌐 *Plataformas:* {sites_fmt}",
            ]
        )

    def format_welcome_keywords_prompt(
        self,
        *,
        locations: list[str],
        display_name: str = "",
        city_just_saved: bool = False,
    ) -> str:
        """Passo 2 do onboarding: confirma as cidades escolhidas e pede as palavras-chave."""
        loc_fmt = self._format_inline_terms(locations)
        header = (
            f"✅ *Cidade(s) salva(s):* {loc_fmt}"
            if city_just_saved
            else (
                f"👋 *Olá, {_sanitize_inline(display_name)}!*"
                if display_name.strip()
                else "👋 *Olá!*"
            )
        )
        return "\n".join(
            [
                header,
                "",
                "🔎 *Passo 2 de 2 — Quais cargos ou palavras-chave você quer monitorar?*",
                "Responda separando por vírgula. Exemplo:",
                "`Auxiliar Administrativo, Suporte TI, Analista de Dados`",
                "",
                f"📍 *Cidades selecionadas:* {loc_fmt} _(adicione ou troque depois com `/cidades`)_",
                f"💻 *Modelos:* {self._format_allowed_models()}",
                "⚙️ Depois você também pode configurar *palavras obrigatórias* e *descarte automático* enviando `/editar`.",
            ]
        )

    def format_all_criteria(
        self,
        search_keywords: list[str],
        required_keywords: list[str],
        exclude_keywords: list[str],
        *,
        locations: list[str] | None = None,
        active: bool = True,
    ) -> str:
        """Exibe o painel completo das configurações individuais do usuário."""
        loc_list = locations or [self.settings.location]
        status_label = "▶️ Ativo" if active else "⏸️ Pausado (use `/retomar`)"
        return "\n".join(
            [
                "⚙️ *SEUS FILTROS DE VAGAS*",
                f"📌 *Status:* {status_label}",
                f"💻 *Modelos:* {self._format_allowed_models()}",
                "",
                f"📍 *Cidades ({len(loc_list)}/{self.settings.max_cities_per_user}):*",
                self._format_bullet_terms(loc_list),
                "",
                f"🔎 *Palavras-chave de busca ({len(search_keywords)}/{self.settings.max_keywords_per_user}):*",
                self._format_bullet_terms(search_keywords, empty="_nenhuma definida_"),
                "",
                f"🔒 *Palavras obrigatórias ({len(required_keywords)}):*",
                self._format_bullet_terms(required_keywords, empty="_nenhuma (opcional)_"),
                "",
                f"🚫 *Descarte automático ({len(exclude_keywords)}):*",
                self._format_bullet_terms(exclude_keywords, empty="_nenhuma (opcional)_"),
                "",
                "✏️ Envie `/editar` para alterar qualquer opção passo a passo, ou `/ajuda` para comandos rápidos.",
            ]
        )

    def format_edit_menu(
        self,
        search_keywords: list[str],
        required_keywords: list[str],
        exclude_keywords: list[str],
        *,
        locations: list[str] | None = None,
    ) -> str:
        """Menu numerado interativo individual para o usuário."""
        loc_list = locations or [self.settings.location]
        return "\n".join(
            [
                "⚙️ *O que você deseja alterar?*",
                "",
                f"*1* — 🔎 Palavras-chave de busca ({len(search_keywords)} salvas)",
                f"*2* — 🔒 Palavras obrigatórias ({len(required_keywords)} salvas)",
                f"*3* — 🚫 Palavras de descarte automático ({len(exclude_keywords)} salvas)",
                f"*4* — 📍 Cidades da busca ({len(loc_list)} salvas)",
                "*0* — ❌ Cancelar",
                "",
                "Responda apenas com o número (`1`, `2`, `3`, `4` ou `0`).",
            ]
        )

    def format_edit_category_prompt(
        self,
        category: str,
        current_terms: list[str],
        *,
        locations: list[str] | None = None,
    ) -> str:
        """Solicita o novo valor para a categoria escolhida no menu `/editar`."""
        if category == "city":
            loc_list = locations or [self.settings.location]
            return "\n".join(
                [
                    f"📍 *Alterando: Cidades da busca* _(máx. {self.settings.max_cities_per_user})_",
                    "",
                    f"📋 *Cidades atuais ({len(loc_list)}):*",
                    self._format_bullet_terms(loc_list),
                    "",
                    "Responda com uma das opções:",
                    "• `add Caucaia, CE; Maracanaú, CE` — adiciona novas cidades",
                    "• `remover Caucaia, CE` — remove cidade(s) da lista",
                    "• `Fortaleza, CE; Recife, PE` — substitui toda a lista",
                    "• `cancelar` — volta sem alterar",
                ]
            )

        meta = {
            "search": (
                "🔎",
                "Palavras-chave de busca",
                f"cargos/termos monitorados (máx. {self.settings.max_keywords_per_user})",
                "Suporte TI, Analista de Dados, Auxiliar Administrativo",
            ),
            "required": (
                "🔒",
                "Palavras obrigatórias",
                "a vaga TEM que conter todas essas palavras",
                "Python, SQL",
            ),
            "exclude": (
                "🚫",
                "Palavras de descarte automático",
                "vagas com qualquer uma dessas palavras no título serão ignoradas",
                "sênior, pleno, gerente, vendas",
            ),
        }
        emoji, title, desc, example = meta[category]
        current_fmt = self._format_inline_terms(current_terms, empty="_vazia_")
        return "\n".join(
            [
                f"{emoji} *Alterando: {title}*",
                f"_{desc}_",
                "",
                f"📋 *Lista atual:* {current_fmt}",
                "",
                "Responda com uma das opções:",
                f"• Novos termos separados por vírgula (substitui tudo): `{example}`",
                "• `add termo1, termo2` — adiciona à lista atual",
                "• `remover termo1` — remove da lista atual",
                "• `limpar` — esvazia esta lista",
                "• `cancelar` — volta sem alterar",
            ]
        )

    def format_rule_list(self, rule_type: str, terms: list[str]) -> str:
        if rule_type == "required":
            header = f"🔒 *Suas palavras obrigatórias ({len(terms)}):*"
            cmd = "/obrigatorias"
            empty_msg = "_nenhuma palavra obrigatória cadastrada._"
        else:
            header = f"🚫 *Suas palavras de descarte automático ({len(terms)}):*"
            cmd = "/descarte"
            empty_msg = "_nenhuma palavra de descarte cadastrada._"

        return "\n".join(
            [
                header,
                self._format_bullet_terms(terms, empty=empty_msg),
                "",
                f"Use `{cmd} add termo1, termo2`, `{cmd} definir termo1, termo2`, `{cmd} remover termo` ou `{cmd} limpar`.",
            ]
        )

    def format_rule_updated(
        self,
        rule_type: str,
        *,
        action: str,
        changed: list[str],
        other: list[str],
        current_terms: list[str],
    ) -> str:
        emoji = "🔒" if rule_type == "required" else "🚫"
        label = "Palavras obrigatórias" if rule_type == "required" else "Descarte automático"

        lines: list[str] = []
        if action == "replace":
            lines.append(f"✅ *{label} atualizadas com sucesso!*")
        elif action == "add":
            if changed:
                lines.append(f"✅ *Adicionadas em {label}:* " + self._format_inline_terms(changed))
            else:
                lines.append(f"ℹ️ *Todos os termos informados já estavam em {label}.*")
            if other:
                lines.append("↩️ *Já existiam:* " + self._format_inline_terms(other))
        elif action == "remove":
            if changed:
                lines.append(f"🗑️ *Removidas de {label}:* " + self._format_inline_terms(changed))
            if other:
                lines.append("ℹ️ *Não encontradas:* " + self._format_inline_terms(other))
        elif action == "clear":
            lines.append(f"🗑️ *{label}: lista limpa com sucesso.*")

        lines.extend(
            [
                "",
                f"{emoji} *{label} ativas ({len(current_terms)}):*",
                self._format_bullet_terms(current_terms, empty="_nenhuma_"),
                "",
                "⚡ Regra aplicada imediatamente para suas próximas buscas (envie `/buscar` se quiser testar agora).",
            ]
        )
        return "\n".join(lines)

    def format_keywords_saved(
        self,
        added: list[str],
        existing: list[str],
        all_keywords: list[str],
        *,
        location: str,
        replaced: bool = False,
        limit_hit: bool = False,
    ) -> str:
        lines: list[str] = []
        if replaced:
            lines.append("✅ *Suas palavras-chave foram atualizadas!*")
        elif added:
            lines.append("✅ *Palavras-chave salvas:* " + self._format_inline_terms(added))
        else:
            lines.append("ℹ️ *Todas as palavras-chave informadas já estavam salvas.*")

        if existing and not replaced:
            lines.append("↩️ *Já estavam na sua lista:* " + self._format_inline_terms(existing))
        if limit_hit:
            lines.append(
                f"ℹ️ _Limite máximo de {self.settings.max_keywords_per_user} palavras-chave por pessoa atingido; extras foram ignoradas._"
            )

        lines.extend(
            [
                "",
                f"📋 *Seu monitoramento ativo ({len(all_keywords)}/{self.settings.max_keywords_per_user}):*",
                self._format_bullet_terms(all_keywords),
                "",
                f"📍 *Local:* {_sanitize_inline(location)} ({self._format_allowed_models()})",
                f"⏱️ *Frequência:* automático a cada {self.settings.scrape_interval_minutes} min",
                "",
                "🔎 Iniciando sua primeira busca agora mesmo! Envie `/editar` para adicionar palavras obrigatórias/descarte ou `/ajuda`.",
            ]
        )
        return "\n".join(lines)

    def format_keywords_removed(
        self,
        removed: list[str],
        not_found: list[str],
        remaining: list[str],
    ) -> str:
        lines: list[str] = []
        if removed:
            lines.append("🗑️ *Removidas:* " + self._format_inline_terms(removed))
        if not_found:
            lines.append("ℹ️ *Não encontradas:* " + self._format_inline_terms(not_found))

        if remaining:
            lines.extend(
                [
                    "",
                    f"📋 *Continuam ativas ({len(remaining)}):*",
                    self._format_bullet_terms(remaining),
                ]
            )
        else:
            lines.extend(
                [
                    "",
                    "👋 Sua lista ficou vazia. Responda com novas palavras-chave separadas por vírgula quando quiser voltar a receber vagas.",
                ]
            )
        return "\n".join(lines)

    def format_cities_updated(
        self,
        *,
        action: str,
        changed: list[str],
        other: list[str],
        current_cities: list[str],
        limit_hit: bool = False,
        trigger_search: bool = False,
    ) -> str:
        lines: list[str] = []
        if action == "replace":
            lines.append("✅ *Cidades atualizadas com sucesso!*")
        elif action == "add":
            if changed:
                lines.append("✅ *Cidade(s) adicionada(s):* " + self._format_inline_terms(changed))
            else:
                lines.append("ℹ️ *Todas as cidades informadas já estavam na sua lista.*")
            if other:
                lines.append("↩️ *Já estavam salvas:* " + self._format_inline_terms(other))
        elif action == "remove":
            if changed:
                lines.append("🗑️ *Cidade(s) removida(s):* " + self._format_inline_terms(changed))
            if other:
                lines.append("ℹ️ *Não encontradas:* " + self._format_inline_terms(other))

        if limit_hit:
            lines.append(
                f"ℹ️ _Limite máximo de {self.settings.max_cities_per_user} cidades por pessoa atingido; extras foram ignoradas._"
            )

        lines.extend(
            [
                "",
                f"📍 *Cidades monitoradas ({len(current_cities)}/{self.settings.max_cities_per_user}):*",
                self._format_bullet_terms(current_cities),
            ]
        )
        if trigger_search:
            lines.extend(["", "🔎 Iniciando busca agora nas suas cidades atualizadas!"])
        return "\n".join(lines)

    def format_help_message(self, *, locations: list[str] | None = None, is_admin: bool = False) -> str:
        loc_fmt = self._format_inline_terms(locations or [self.settings.location])
        lines = [
            "ℹ️ *Comandos do Bot Monitor de Vagas*",
            "",
            "⚙️ *Gerenciar tudo:*",
            "• `/filtros` — Mostra suas cidades, palavras-chave, obrigatórias e descarte",
            "• `/editar` — Menu interativo (`1`, `2`, `3`, `4`)",
            "• `/buscar` — Faz uma pesquisa imediata agora",
            "• `/parar` — Para somente a rodada atual (continua normal na próxima hora)",
            "• `/pausar` | `/retomar` — Pausa ou retoma todas as buscas automáticas",
            "",
            "📍 *Cidades (pode ter várias!):*",
            "• `/cidades` — Lista ou edita suas cidades",
            "• `/cidades add Caucaia, CE; Maracanaú, CE` — Adiciona cidades",
            "• `/cidades definir Fortaleza, CE; Recife, PE` — Substitui todas",
            "• `/cidades remover Caucaia, CE` — Remove cidade(s)",
            "",
            "🔎 *Palavras-chave de busca:*",
            "• `/add termo1, termo2` | `/definir ...` | `/remover ...` | `/limpar`",
            "",
            "🔒 *Palavras obrigatórias:*",
            "• `/obrigatorias` | `/obrigatorias add ...` | `/obrigatorias remover ...` | `/obrigatorias limpar`",
            "",
            "🚫 *Descarte automático:*",
            "• `/descarte` | `/descarte add ...` | `/descarte remover ...` | `/descarte limpar`",
            "",
            f"📍 *Suas cidades:* {loc_fmt} | 💻 *Modelos:* {self._format_allowed_models()}",
        ]
        if is_admin:
            lines.extend(
                [
                    "",
                    "🛡️ *Categoria Admin (exclusivo):*",
                    "• `/admin` — Abre o Painel Admin interativo",
                    "• `/stats` — Quantos números estão usando o bot e métricas",
                    "• `/usuarios` — Lista todos os números cadastrados",
                    "• `/expulsar <numero>` — Expulsa e bloqueia um número do bot",
                    "• `/desbanir <numero>` | `/banidos` — Libera ou lista números expulsos",
                ]
            )
        return "\n".join(lines)

    def format_admin_menu(self, stats: dict[str, int]) -> str:
        """Menu interativo exclusivo da categoria Admin."""
        return "\n".join(
            [
                "🛡️ *CATEGORIA ADMIN — PAINEL DE CONTROLE*",
                "",
                f"👥 *Números usando o bot:* {stats.get('total_users', 0)} ({stats.get('active_users', 0)} ativos | {stats.get('banned_users', 0)} banidos)",
                "",
                "*1* — 📊 Ver estatísticas (quantos números e envios)",
                "*2* — 👥 Ver quais números estão usando o bot",
                "*3* — 🚫 Expulsar (banir) um número do bot",
                "*4* — ✅ Ver banidos / desbanir um número",
                "*0* — ❌ Sair do painel admin",
                "",
                "Responda com o número (`1`, `2`, `3`, `4` ou `0`) ou use os comandos diretos: `/usuarios`, `/expulsar <numero>`, `/desbanir <numero>`.",
            ]
        )

    def format_admin_stats(self, stats: dict[str, int]) -> str:
        total = stats.get("total_users", 0)
        active = stats.get("active_users", 0)
        paused = max(0, total - active)
        return "\n".join(
            [
                "📊 *ESTATÍSTICAS GLOBAIS DO BOT*",
                "",
                f"👥 *Total de números usando o bot:* {total}",
                f"   • ▶️ Ativos: {active}",
                f"   • ⏸️ Pausados: {paused}",
                f"   • 🚫 Expulsos/banidos: {stats.get('banned_users', 0)}",
                f"🔎 *Palavras-chave:* {stats.get('total_keywords', 0)} total ({stats.get('unique_keywords', 0)} termos únicos)",
                f"🚨 *Alertas enviados:* {stats.get('sent_jobs', 0)} (falhas: {stats.get('failed_jobs', 0)})",
                f"🔄 *Ciclos executados:* {stats.get('total_runs', 0)}",
                "",
                "Use `/usuarios` para ver cada número ou `/expulsar <numero>` para remover alguém.",
            ]
        )

    def format_admin_users_list(self, users: list[dict[str, object]]) -> list[str]:
        """Formata a lista completa de números usando o bot (paginada se exceder limite do WhatsApp)."""
        if not users:
            return ["👥 *Nenhum número cadastrado no bot ainda.*"]

        header = f"👥 *NÚMEROS USANDO O BOT ({len(users)})*\n"
        entries: list[str] = []
        for idx, item in enumerate(users, start=1):
            raw_jid = str(item.get("reply_jid") or item.get("user_id") or "")
            number = raw_jid.split("@", 1)[0]
            name = _sanitize_inline(str(item.get("display_name") or "")) or "Sem nome"
            status_icon = "▶️" if bool(item.get("active")) else "⏸️"
            loc = _sanitize_inline(str(item.get("location") or ""))
            kw_count = int(item.get("kw_count") or 0)
            sent_count = int(item.get("sent_count") or 0)
            entries.append(
                f"*{idx}.* `{number}` — {name} {status_icon}\n"
                f"   📍 {loc} | 🔎 {kw_count} palavra(s) | 🚨 {sent_count} enviada(s)"
            )

        footer = "\n\n🚫 Para expulsar algum número, envie: `/expulsar <numero>`"
        messages: list[str] = []
        current = header
        for entry in entries:
            candidate = f"{current}\n{entry}"
            if len(candidate) + len(footer) > MAX_WHATSAPP_CHARS and current != header:
                messages.append(current.strip())
                current = f"👥 *NÚMEROS USANDO O BOT (cont.)*\n\n{entry}"
            else:
                current = candidate
        messages.append((current + footer).strip())
        return messages

    def format_admin_banned_list(self, banned: list[dict[str, object]]) -> str:
        if not banned:
            return "🛡️ *Nenhum número banido/expulso no momento.*"
        lines = [f"🚫 *NÚMEROS EXPULSOS/BANIDOS ({len(banned)}):*", ""]
        for idx, item in enumerate(banned, start=1):
            num = str(item.get("raw_number") or item.get("user_id") or "")
            lines.append(f"*{idx}.* `{num}`")
        lines.extend(["", "✅ Para liberar algum número novamente, envie: `/desbanir <numero>`"])
        return "\n".join(lines)

    @staticmethod
    def _format_inline_terms(terms: list[str], *, empty: str = "_nenhuma_") -> str:
        if not terms:
            return empty
        return ", ".join(f"`{kw}`" for kw in terms)

    @staticmethod
    def _format_bullet_terms(terms: list[str], *, empty: str = "_nenhuma_") -> str:
        if not terms:
            return empty
        return "\n".join(f"• `{kw}`" for kw in terms)

    def _format_allowed_models(self) -> str:
        models = set(self.settings.work_models)
        if "any" in models or {"remote", "hybrid", "onsite"}.issubset(models):
            return "Presencial, Remoto e Híbrido"
        labels = {
            "onsite": "Presencial",
            "remote": "Remoto",
            "hybrid": "Híbrido",
        }
        return ", ".join(labels[m] for m in ("onsite", "remote", "hybrid") if m in models)

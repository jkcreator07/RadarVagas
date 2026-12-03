"""Validação e carregamento tipado das configurações via Pydantic Settings."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Annotated, Any

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

SUPPORTED_SITES: frozenset[str] = frozenset({"linkedin", "indeed", "glassdoor", "google"})
SUPPORTED_WORK_MODELS: frozenset[str] = frozenset({"remote", "hybrid", "onsite", "any"})
SUPPORTED_LOG_LEVELS: frozenset[str] = frozenset(
    {"TRACE", "DEBUG", "INFO", "SUCCESS", "WARNING", "ERROR", "CRITICAL"}
)


def _parse_str_list(value: Any) -> list[str]:
    """Converte string separada por vírgulas ou JSON array em lista limpa de strings."""
    if value is None:
        return []
    if isinstance(value, list):
        return [str(item).strip() for item in value if str(item).strip()]
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return []
        if raw.startswith("["):
            try:
                parsed = json.loads(raw)
                if isinstance(parsed, list):
                    return [str(item).strip() for item in parsed if str(item).strip()]
            except json.JSONDecodeError:
                pass
        return [item.strip() for item in raw.split(",") if item.strip()]
    raise ValueError(f"Não foi possível converter valor em lista de strings: {value!r}")


class Settings(BaseSettings):
    """Configurações centralizadas da aplicação carregadas a partir de `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ------------------------------------------------------------------
    # Coleta / Scraping (python-jobspy)
    # ------------------------------------------------------------------
    search_terms: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description=(
            "Termos iniciais opcionais (separados por vírgula). "
            "Se vazio, o bot solicita as palavras-chave ao usuário e salva no SQLite."
        ),
    )
    prompt_for_keywords: bool = Field(
        default=True,
        description=(
            "Quando True e não houver palavras-chave salvas no banco, "
            "o bot solicita ao usuário pelo WhatsApp (ou terminal interativo)."
        ),
    )
    sites: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: ["linkedin", "indeed", "glassdoor", "google"],
        description="Plataformas monitoradas: linkedin, indeed, glassdoor, google.",
    )
    location: str = Field(
        default="Fortaleza, CE",
        description="Localização usada nas buscas (padrão: Fortaleza, CE).",
    )
    country_indeed: str = Field(
        default="Brazil",
        description="País utilizado pelo JobSpy para Indeed e Glassdoor.",
    )
    results_wanted: int = Field(
        default=20,
        ge=1,
        le=100,
        description="Quantidade máxima de vagas coletadas por termo e plataforma.",
    )
    hours_old: int = Field(
        default=24,
        ge=1,
        le=720,
        description="Janela máxima de publicação das vagas (em horas).",
    )
    is_remote_only_scrape: bool = Field(
        default=False,
        description="False para buscar vagas presenciais, híbridas e remotas.",
    )
    linkedin_fetch_description: bool = Field(
        default=False,
        description="Busca descrição completa no LinkedIn (mais lento e sujeito a rate-limit).",
    )
    google_search_term_template: str = Field(
        default="{term} vagas {location}",
        description="Template de consulta enviado ao parâmetro google_search_term.",
    )
    proxies: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description="Lista opcional de proxies HTTP/SOCKS para o python-jobspy.",
    )
    scrape_min_delay_seconds: float = Field(
        default=4.0,
        ge=0.0,
        le=120.0,
        description="Atraso mínimo entre requisições de scraping (rate-limit).",
    )
    scrape_max_delay_seconds: float = Field(
        default=9.0,
        ge=0.0,
        le=300.0,
        description="Atraso máximo entre requisições de scraping (jitter anti-bloqueio).",
    )
    scrape_max_retries: int = Field(
        default=3,
        ge=1,
        le=10,
        description="Tentativas máximas em caso de falha transitória no scraping.",
    )
    scrape_backoff_base_seconds: float = Field(
        default=5.0,
        ge=1.0,
        le=120.0,
        description="Base do backoff exponencial entre tentativas de scraping.",
    )
    scrape_per_site_fallback: bool = Field(
        default=True,
        description="Se a coleta combinada falhar, tenta cada plataforma isoladamente.",
    )

    # ------------------------------------------------------------------
    # Motor de Filtragem
    # ------------------------------------------------------------------
    keywords_include: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description="Palavras-chave positivas extras (opcional; deixe vazio para aceitar todas dos termos buscados).",
    )
    keywords_required: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description="Palavras-chave obrigatórias (todas devem casar, se preenchido).",
    )
    keywords_exclude: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: ["estágio", "estagiário", "estagiario", "aprendiz"],
        description="Palavras-chave negativas que descartam a vaga.",
    )
    companies_exclude: Annotated[list[str], NoDecode] = Field(
        default_factory=list,
        description="Empresas ou consultorias bloqueadas.",
    )
    work_models: Annotated[list[str], NoDecode] = Field(
        default_factory=lambda: ["remote", "hybrid", "onsite"],
        description="Modelos aceitos: remote, hybrid, onsite ou any (padrão: todos).",
    )
    filter_match_description: bool = Field(
        default=True,
        description="Inclui a descrição da vaga na busca por palavras-chave positivas/obrigatórias.",
    )
    exclude_in_description: bool = Field(
        default=False,
        description="Aplica palavras-chave negativas também na descrição (por padrão apenas no título).",
    )
    min_salary: float | None = Field(
        default=None,
        ge=0.0,
        description="Salário mínimo opcional (só filtra vagas que informam faixa salarial).",
    )

    # ------------------------------------------------------------------
    # Agendamento (APScheduler)
    # ------------------------------------------------------------------
    scrape_interval_minutes: int = Field(
        default=30,
        ge=1,
        le=1440,
        description="Intervalo em minutos entre ciclos de monitoramento.",
    )
    scrape_jitter_seconds: int = Field(
        default=120,
        ge=0,
        le=3600,
        description="Variação aleatória (jitter) em segundos no agendamento.",
    )
    run_on_startup: bool = Field(
        default=True,
        description="Executa um ciclo imediatamente ao iniciar o bot (se houver palavras-chave salvas).",
    )
    timezone: str = Field(
        default="America/Sao_Paulo",
        description="Fuso horário IANA utilizado pelo agendador e formatação.",
    )

    # ------------------------------------------------------------------
    # WhatsApp / Evolution API + Webhook de Comandos
    # ------------------------------------------------------------------
    evolution_api_url: str = Field(
        default="http://evolution-api:8080",
        description="URL base da Evolution API.",
    )
    evolution_api_key: str = Field(
        ...,
        min_length=1,
        description="Chave de autenticação (apikey) da Evolution API.",
    )
    evolution_instance: str = Field(
        default="job-alert-bot",
        min_length=1,
        description="Nome da instância conectada na Evolution API.",
    )
    whatsapp_recipient: str | None = Field(
        default=None,
        description=(
            "Opcional: número do administrador/dono (ex.: 5585999999999). "
            "No modo multiusuário qualquer pessoa que mandar mensagem ao bot é cadastrada automaticamente."
        ),
    )
    admin_whatsapp: str | None = Field(
        default=None,
        description="Número do administrador autorizado para o painel /admin, /usuarios, /stats e /expulsar.",
    )
    multi_user_mode: bool = Field(
        default=True,
        description="Quando True, qualquer pessoa que enviar mensagem ao bot pode cadastrar suas palavras-chave e receber vagas.",
    )
    allow_self_chat: bool = Field(
        default=False,
        description="False (recomendado para número dedicado do bot): ignora mensagens enviadas pelo próprio aparelho do bot.",
    )
    allow_groups: bool = Field(
        default=False,
        description="False (recomendado): ignora mensagens vindas de grupos do WhatsApp.",
    )
    max_keywords_per_user: int = Field(
        default=10,
        ge=1,
        le=50,
        description="Limite máximo de palavras-chave de busca por usuário (proteção contra abuso).",
    )
    max_cities_per_user: int = Field(
        default=5,
        ge=1,
        le=20,
        description="Limite máximo de cidades monitoradas por usuário.",
    )
    max_alerts_per_user_per_run: int = Field(
        default=15,
        ge=1,
        le=100,
        description="Limite máximo de alertas enviados por usuário em cada ciclo.",
    )
    manual_search_cooldown_minutes: int = Field(
        default=5,
        ge=0,
        le=120,
        description="Tempo mínimo (minutos) entre comandos /buscar manuais por usuário.",
    )
    webhook_enabled: bool = Field(
        default=True,
        description="Habilita servidor HTTP interno para receber palavras-chave e comandos do WhatsApp.",
    )
    webhook_host: str = Field(
        default="0.0.0.0",
        description="Endereço de bind do servidor de webhook interno.",
    )
    webhook_port: int = Field(
        default=8000,
        ge=1,
        le=65535,
        description="Porta do servidor de webhook interno.",
    )
    webhook_public_url: str = Field(
        default="http://job-alert-bot:8000/webhook",
        description="URL acessível pela Evolution API para entrega de eventos MESSAGES_UPSERT.",
    )
    whatsapp_send_delay_seconds: float = Field(
        default=2.5,
        ge=0.5,
        le=60.0,
        description="Intervalo entre envios consecutivos para proteção anti-ban.",
    )
    whatsapp_timeout_seconds: float = Field(
        default=20.0,
        ge=5.0,
        le=120.0,
        description="Timeout HTTP para chamadas à Evolution API.",
    )
    whatsapp_max_retries: int = Field(
        default=3,
        ge=1,
        le=10,
        description="Tentativas máximas ao enviar uma mensagem via Evolution API.",
    )
    whatsapp_link_preview: bool = Field(
        default=False,
        description="Ativa ou desativa preview automático de links no WhatsApp.",
    )
    whatsapp_batch_mode: bool = Field(
        default=False,
        description="Quando True, agrupa vagas em resumo(s) em vez de 1 mensagem por vaga.",
    )
    max_alerts_per_run: int = Field(
        default=25,
        ge=1,
        le=200,
        description="Limite máximo de vagas enviadas por ciclo (excedente fica para o próximo).",
    )
    send_startup_message: bool = Field(
        default=False,
        description="Envia uma mensagem de confirmação no WhatsApp ao iniciar o serviço.",
    )
    include_description_snippet: bool = Field(
        default=True,
        description="Inclui um resumo curto da descrição no alerta do WhatsApp.",
    )
    description_snippet_max_chars: int = Field(
        default=280,
        ge=50,
        le=1000,
        description="Tamanho máximo do resumo da descrição.",
    )

    # ------------------------------------------------------------------
    # Banco de Dados e Logs
    # ------------------------------------------------------------------
    database_url: str | None = Field(
        default=None,
        description=(
            "URL PostgreSQL opcional (ex.: Neon/Supabase para deploy no Render). "
            "Quando vazia, utiliza SQLite local em DB_PATH."
        ),
    )
    db_path: Path = Field(
        default=Path("data/jobs.db"),
        description="Caminho do arquivo SQLite persistente (usado quando DATABASE_URL não está definida).",
    )
    db_retention_days: int = Field(
        default=90,
        ge=0,
        le=3650,
        description="Dias de retenção de histórico no SQLite (0 desativa limpeza automática).",
    )
    log_file: Path = Field(
        default=Path("logs/bot.log"),
        description="Arquivo de logs com rotação gerenciada pela loguru.",
    )
    log_level: str = Field(
        default="INFO",
        description="Nível mínimo de log (DEBUG, INFO, WARNING, ERROR, CRITICAL).",
    )
    log_rotation: str = Field(
        default="10 MB",
        description="Política de rotação de arquivos da loguru (ex.: '10 MB', '1 day').",
    )
    log_retention: str = Field(
        default="14 days",
        description="Política de retenção de logs antigos da loguru.",
    )

    # ------------------------------------------------------------------
    # Validadores
    # ------------------------------------------------------------------
    @field_validator(
        "search_terms",
        "sites",
        "proxies",
        "keywords_include",
        "keywords_required",
        "keywords_exclude",
        "companies_exclude",
        "work_models",
        mode="before",
    )
    @classmethod
    def _validate_list_fields(cls, value: Any) -> list[str]:
        return _parse_str_list(value)

    @field_validator("sites")
    @classmethod
    def _validate_sites(cls, value: list[str]) -> list[str]:
        normalized = [site.lower() for site in value]
        if not normalized:
            raise ValueError("SITES deve conter pelo menos uma plataforma.")
        invalid = [site for site in normalized if site not in SUPPORTED_SITES]
        if invalid:
            raise ValueError(
                f"Plataforma(s) inválida(s) em SITES: {invalid}. "
                f"Permitidas: {sorted(SUPPORTED_SITES)}"
            )
        return list(dict.fromkeys(normalized))

    @field_validator("work_models")
    @classmethod
    def _validate_work_models(cls, value: list[str]) -> list[str]:
        normalized = [model.lower() for model in value]
        if not normalized:
            return ["remote", "hybrid", "onsite"]
        invalid = [model for model in normalized if model not in SUPPORTED_WORK_MODELS]
        if invalid:
            raise ValueError(
                f"Modelo(s) de trabalho inválido(s) em WORK_MODELS: {invalid}. "
                f"Permitidos: {sorted(SUPPORTED_WORK_MODELS)}"
            )
        return list(dict.fromkeys(normalized))

    @field_validator("evolution_api_url", "webhook_public_url")
    @classmethod
    def _validate_http_url(cls, value: str) -> str:
        cleaned = value.strip().rstrip("/")
        if not cleaned.startswith(("http://", "https://")):
            raise ValueError(f"URL inválida (deve começar com http:// ou https://): {value!r}")
        return cleaned

    @field_validator("log_level")
    @classmethod
    def _validate_log_level(cls, value: str) -> str:
        upper = value.strip().upper()
        if upper not in SUPPORTED_LOG_LEVELS:
            raise ValueError(
                f"LOG_LEVEL inválido: {value!r}. Permitidos: {sorted(SUPPORTED_LOG_LEVELS)}"
            )
        return upper

    @field_validator("whatsapp_recipient", "admin_whatsapp", mode="before")
    @classmethod
    def _validate_optional_str(cls, value: Any) -> str | None:
        if value is None:
            return None
        cleaned = str(value).strip()
        return cleaned if cleaned else None

    @field_validator("database_url", mode="before")
    @classmethod
    def _validate_database_url(cls, value: Any) -> str | None:
        if value is None:
            return None
        cleaned = str(value).strip()
        if not cleaned:
            return None
        if cleaned.startswith("postgres://"):
            cleaned = "postgresql://" + cleaned.removeprefix("postgres://")
        if not cleaned.startswith("postgresql://"):
            raise ValueError(
                "DATABASE_URL deve começar com postgresql:// (ou deixe vazia para usar SQLite)."
            )
        return cleaned

    @field_validator("min_salary", mode="before")
    @classmethod
    def _validate_optional_float(cls, value: Any) -> Any:
        if value is None or (isinstance(value, str) and not value.strip()):
            return None
        return value

    @model_validator(mode="after")
    def _validate_delay_range(self) -> "Settings":
        if self.scrape_max_delay_seconds < self.scrape_min_delay_seconds:
            raise ValueError(
                "SCRAPE_MAX_DELAY_SECONDS deve ser maior ou igual a SCRAPE_MIN_DELAY_SECONDS."
            )

        # Compatibilidade automática com Render (injeta PORT e RENDER_EXTERNAL_URL)
        render_port = os.environ.get("PORT", "").strip()
        if render_port.isdigit() and "WEBHOOK_PORT" not in os.environ:
            self.webhook_port = int(render_port)

        render_url = os.environ.get("RENDER_EXTERNAL_URL", "").strip().rstrip("/")
        if render_url and "WEBHOOK_PUBLIC_URL" not in os.environ:
            self.webhook_public_url = f"{render_url}/webhook"

        if not self.admin_whatsapp and self.whatsapp_recipient:
            self.admin_whatsapp = self.whatsapp_recipient

        if not self.multi_user_mode and not self.whatsapp_recipient:
            raise ValueError(
                "WHATSAPP_RECIPIENT é obrigatório quando MULTI_USER_MODE=false."
            )

        return self


def load_settings() -> Settings:
    """Carrega e valida as configurações da aplicação."""
    return Settings()

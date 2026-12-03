"""Wrapper resiliente do python-jobspy com tratamento de erros e rate-limit."""

from __future__ import annotations

import hashlib
import math
import random
import re
import time
import unicodedata
from dataclasses import dataclass
from datetime import date, datetime
from difflib import SequenceMatcher
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import pandas as pd
from jobspy import scrape_jobs
from loguru import logger

from src.config import Settings

# Parâmetros de rastreamento que variam entre execuções e atrapalham a deduplicação
TRACKING_QUERY_PARAMS: frozenset[str] = frozenset(
    {
        "utm_source",
        "utm_medium",
        "utm_campaign",
        "utm_term",
        "utm_content",
        "refid",
        "trackingid",
        "trk",
        "ebp",
        "position",
        "pagenum",
        "from",
        "advn",
        "xkcb",
        "vjs",
    }
)

CURRENCY_SYMBOLS: dict[str, str] = {
    "BRL": "R$",
    "USD": "US$",
    "EUR": "€",
    "GBP": "£",
    "CAD": "C$",
}

INTERVAL_LABELS: dict[str, str] = {
    "yearly": "ano",
    "monthly": "mês",
    "weekly": "semana",
    "daily": "dia",
    "hourly": "hora",
}


def normalize_text(text: str) -> str:
    """Remove acentos, espaços duplicados e converte para minúsculas."""
    normalized = unicodedata.normalize("NFKD", text or "")
    stripped = "".join(ch for ch in normalized if not unicodedata.combining(ch))
    return re.sub(r"\s+", " ", stripped).strip().lower()


def normalize_title_clean(title: str) -> str:
    """Normaliza o título removendo pontuação supérflua para comparação entre plataformas."""
    norm = normalize_text(title)
    cleaned = re.sub(r"[^a-z0-9\s+#]+", " ", norm)
    return re.sub(r"\s+", " ", cleaned).strip()


def extract_title_core(title: str) -> str:
    """Extrai o núcleo principal do cargo antes de sufixos de unidade/cidade (`-`, `|`, `(`)."""
    norm = normalize_text(title)
    core = re.split(r"\s+[-–—|]\s+|\s*\(", norm, maxsplit=1)[0]
    cleaned = re.sub(r"[^a-z0-9\s+#]+", " ", core)
    return re.sub(r"\s+", " ", cleaned).strip()


def normalize_company_clean(company: str) -> str:
    """Normaliza nome da empresa removendo sufixos societários (LTDA, S.A., etc.) e pontuação."""
    norm = normalize_text(company)
    norm = re.sub(r"\b(ltda|s/?a|eireli|me|epp|inc|llc|corp|brasil|brazil)\b", " ", norm)
    cleaned = re.sub(r"[^a-z0-9\s]+", " ", norm)
    return re.sub(r"\s+", " ", cleaned).strip()


_SENIORITY_TOKENS: frozenset[str] = frozenset(
    {
        "estagio",
        "estagiario",
        "estagiaria",
        "aprendiz",
        "trainee",
        "jr",
        "junior",
        "pl",
        "pleno",
        "plena",
        "sr",
        "senior",
        "i",
        "ii",
        "iii",
        "iv",
        "lider",
        "coordenador",
        "coordenadora",
        "gerente",
        "especialista",
    }
)


def _extract_seniority_set(title_clean: str) -> set[str]:
    return {tok for tok in title_clean.split() if tok in _SENIORITY_TOKENS}


def are_jobs_equivalent(
    title_a: str,
    company_a: str,
    title_b: str,
    company_b: str,
) -> bool:
    """Detecta se duas vagas representam a mesma oportunidade (inclusive com erros de digitação ou sufixos)."""
    ta = normalize_title_clean(title_a)
    tb = normalize_title_clean(title_b)
    ca = normalize_company_clean(company_a)
    cb = normalize_company_clean(company_b)

    if not ta or not tb or not ca or not cb:
        return False
    if ca in {"empresa nao informada", "confidencial", "confidential", "n a"} or cb in {
        "empresa nao informada",
        "confidencial",
        "confidential",
        "n a",
    }:
        return False

    # Níveis de senioridade explícitos diferentes (ex.: Júnior vs Sênior, I vs II) são vagas distintas
    sen_a = _extract_seniority_set(ta)
    sen_b = _extract_seniority_set(tb)
    if sen_a and sen_b and sen_a != sen_b:
        return False

    company_sim = SequenceMatcher(None, ca, cb).ratio()
    title_sim = SequenceMatcher(None, ta, tb).ratio()

    # Caso 1: Título praticamente idêntico com pequena variação/erro de digitação no nome da empresa
    # Ex.: "Instituto do Câncer do Ceará" vs "Instituo do Câncer do Ceará"
    if title_sim >= 0.92 and company_sim >= 0.78:
        return True

    # Caso 2: Mesma empresa e título praticamente igual ou mesmo núcleo do cargo antes de "- Cidade/Detalhes"
    # Ex.: "Analista de Logística" vs "ANALISTA DE LOGÍSTICA - Distrito Industrial III (...)"
    if company_sim >= 0.90:
        if title_sim >= 0.92:
            return True
        core_a = extract_title_core(title_a)
        core_b = extract_title_core(title_b)
        if len(core_a) >= 10 and core_a == core_b:
            return True

    return False


def normalize_url(url: str) -> str:
    """Normaliza a URL da vaga removendo parâmetros de rastreamento."""
    raw = (url or "").strip()
    if not raw:
        return ""
    try:
        parsed = urlparse(raw)
        filtered_params = [
            (key, val)
            for key, val in parse_qsl(parsed.query, keep_blank_values=False)
            if key.lower() not in TRACKING_QUERY_PARAMS
        ]
        filtered_params.sort(key=lambda pair: pair[0].lower())
        clean_query = urlencode(filtered_params)
        clean_path = parsed.path.rstrip("/")
        return urlunparse(
            (
                parsed.scheme.lower(),
                parsed.netloc.lower(),
                clean_path,
                "",
                clean_query,
                "",
            )
        )
    except Exception:
        return raw


def _is_missing(value: Any) -> bool:
    """Verifica se o valor proveniente de um DataFrame pandas é nulo/NaN."""
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    try:
        result = pd.isna(value)
        if isinstance(result, bool):
            return result
    except (TypeError, ValueError):
        pass
    return False


def _clean_str(value: Any) -> str:
    if _is_missing(value):
        return ""
    text = str(value).strip()
    return "" if text.lower() in {"nan", "none", "null", "nat"} else text


def _clean_optional_str(value: Any) -> str | None:
    cleaned = _clean_str(value)
    return cleaned if cleaned else None


def _clean_optional_float(value: Any) -> float | None:
    if _is_missing(value):
        return None
    try:
        parsed = float(value)
        return None if math.isnan(parsed) or math.isinf(parsed) else parsed
    except (TypeError, ValueError):
        return None


def _clean_optional_bool(value: Any) -> bool | None:
    if _is_missing(value):
        return None
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in {"true", "1", "yes", "sim"}:
        return True
    if text in {"false", "0", "no", "nao", "não"}:
        return False
    return None


def _clean_date_str(value: Any) -> str | None:
    if _is_missing(value):
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    cleaned = _clean_str(value)
    return cleaned[:10] if cleaned else None


def _format_money(amount: float, currency: str | None) -> str:
    symbol = CURRENCY_SYMBOLS.get((currency or "").upper(), (currency or "").upper())
    if amount >= 1000:
        formatted = f"{amount:,.0f}".replace(",", ".")
    else:
        formatted = f"{amount:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
    return f"{symbol} {formatted}".strip()


@dataclass(slots=True)
class JobListing:
    """Modelo canônico de uma vaga coletada pelo python-jobspy."""

    site: str
    title: str
    company: str
    location: str
    job_url: str
    external_id: str | None = None
    job_url_direct: str | None = None
    description: str = ""
    job_type: str | None = None
    is_remote: bool | None = None
    date_posted: str | None = None
    min_amount: float | None = None
    max_amount: float | None = None
    currency: str | None = None
    interval: str | None = None
    search_term: str = ""

    @property
    def best_url(self) -> str:
        """Retorna a melhor URL disponível para acesso à vaga."""
        return self.job_url or self.job_url_direct or ""

    @property
    def normalized_url(self) -> str:
        return normalize_url(self.best_url)

    @property
    def direct_url_key(self) -> str | None:
        """Hash determinístico da URL direta da vaga, quando diferente da URL principal."""
        direct = normalize_url(self.job_url_direct or "")
        if not direct or direct == self.normalized_url:
            return None
        return hashlib.sha256(f"url|{direct}".encode("utf-8")).hexdigest()

    @property
    def dedup_key(self) -> str:
        """Chave determinística SHA-256 para deduplicação da vaga."""
        if self.normalized_url:
            basis = f"url|{self.normalized_url}"
        elif self.external_id:
            basis = f"ext|{self.site.lower()}|{self.external_id.strip()}"
        else:
            basis = "|".join(
                [
                    "meta",
                    self.site.lower(),
                    normalize_text(self.title),
                    normalize_text(self.company),
                    normalize_text(self.location),
                ]
            )
        return hashlib.sha256(basis.encode("utf-8")).hexdigest()

    @property
    def fingerprint(self) -> str | None:
        """Assinatura cross-platform (título + empresa) para evitar alertas duplicados entre sites."""
        title_norm = normalize_text(self.title)
        company_norm = normalize_text(self.company)
        if not title_norm or not company_norm or company_norm in {"confidencial", "confidential", "n/a"}:
            return None
        basis = f"{title_norm}|{company_norm}"
        return hashlib.sha256(basis.encode("utf-8")).hexdigest()

    @property
    def salary_display(self) -> str | None:
        """Formata a faixa salarial de forma legível, quando informada."""
        if self.min_amount is None and self.max_amount is None:
            return None
        interval_label = INTERVAL_LABELS.get((self.interval or "").lower(), self.interval or "")
        suffix = f" / {interval_label}" if interval_label else ""
        if self.min_amount is not None and self.max_amount is not None:
            if abs(self.min_amount - self.max_amount) < 1e-6:
                return f"{_format_money(self.min_amount, self.currency)}{suffix}"
            return (
                f"{_format_money(self.min_amount, self.currency)} - "
                f"{_format_money(self.max_amount, self.currency)}{suffix}"
            )
        amount = self.min_amount if self.min_amount is not None else self.max_amount
        assert amount is not None
        return f"{_format_money(amount, self.currency)}{suffix}"


class JobScraper:
    """Coletor de vagas baseado no python-jobspy com rate-limit, retry e fallback por site."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def scrape_all(
        self,
        search_terms: list[str] | None = None,
        location: str | None = None,
    ) -> list[JobListing]:
        """Executa a coleta para todos os termos informados em uma localização."""
        collected: list[JobListing] = []
        seen_keys: set[str] = set()
        terms = search_terms if search_terms is not None else self.settings.search_terms
        target_location = (location or self.settings.location).strip()

        if not terms:
            logger.warning("Nenhum termo de busca disponível para scraping.")
            return []

        logger.info(
            "Iniciando coleta de vagas | termos={} | sites={} | local='{}' | janela={}h",
            terms,
            self.settings.sites,
            target_location,
            self.settings.hours_old,
        )

        for index, term in enumerate(terms):
            if index > 0:
                self._sleep_with_jitter()

            term_jobs = self._scrape_term(term, location=target_location)
            added = 0
            for job in term_jobs:
                if job.dedup_key not in seen_keys:
                    seen_keys.add(job.dedup_key)
                    collected.append(job)
                    added += 1

            logger.info(
                "Coleta concluída para termo '{}' ({}) | brutas={} | únicas_adicionadas={}",
                term,
                target_location,
                len(term_jobs),
                added,
            )

        logger.info("Total de vagas únicas coletadas ({}): {}", target_location, len(collected))
        return collected

    def scrape_batch_queries(
        self,
        queries: list[tuple[str, str]],
    ) -> dict[tuple[str, str], list[JobListing]]:
        """Coleta escalável multiusuário: executa cada par único `(location_norm, term_norm)` apenas 1 vez.

        Args:
            queries: lista de pares `(location, term)` com valores originais.

        Returns:
            Mapa `{(normalize_text(location), normalize_text(term)): [JobListing, ...]}`.
        """
        unique_queries: dict[tuple[str, str], tuple[str, str]] = {}
        for loc, term in queries:
            loc_clean = (loc or self.settings.location).strip()
            term_clean = (term or "").strip()
            key = (normalize_text(loc_clean), normalize_text(term_clean))
            if key[0] and key[1] and key not in unique_queries:
                unique_queries[key] = (loc_clean, term_clean)

        results: dict[tuple[str, str], list[JobListing]] = {}
        total = len(unique_queries)
        logger.info("Coleta compartilhada multiusuário iniciada | consultas_únicas={}", total)

        for idx, (key, (loc_clean, term_clean)) in enumerate(unique_queries.items()):
            if idx > 0:
                self._sleep_with_jitter()
            jobs = self._scrape_term(term_clean, location=loc_clean)
            results[key] = jobs
            logger.info(
                "Consulta ({}/{}) concluída | termo='{}' | local='{}' | vagas={}",
                idx + 1,
                total,
                term_clean,
                loc_clean,
                len(jobs),
            )

        return results

    def _scrape_term(self, term: str, *, location: str | None = None) -> list[JobListing]:
        """Coleta um termo em lote; faz fallback por plataforma se ocorrer falha."""
        target_location = (location or self.settings.location).strip()
        try:
            df = self._call_jobspy_with_retry(
                sites=self.settings.sites,
                term=term,
                location=target_location,
            )
            return self._dataframe_to_listings(df, search_term=term, default_location=target_location)
        except Exception as exc:
            if not self.settings.scrape_per_site_fallback or len(self.settings.sites) <= 1:
                logger.error("Falha na coleta para termo '{}' ({}): {}", term, target_location, exc)
                return []

            logger.warning(
                "Coleta combinada falhou para '{}' em '{}' ({}). Ativando fallback por plataforma...",
                term,
                target_location,
                exc,
            )

        fallback_jobs: list[JobListing] = []
        for idx, site in enumerate(self.settings.sites):
            if idx > 0:
                self._sleep_with_jitter()
            try:
                df = self._call_jobspy_with_retry(
                    sites=[site],
                    term=term,
                    location=target_location,
                )
                site_jobs = self._dataframe_to_listings(
                    df,
                    search_term=term,
                    default_location=target_location,
                )
                logger.debug("Fallback '{}' em {}: {} vagas", term, site, len(site_jobs))
                fallback_jobs.extend(site_jobs)
            except Exception as site_exc:
                logger.error(
                    "Fallback falhou para termo '{}' na plataforma '{}': {}",
                    term,
                    site,
                    site_exc,
                )
        return fallback_jobs

    def _call_jobspy_with_retry(
        self,
        sites: list[str],
        term: str,
        *,
        location: str | None = None,
    ) -> pd.DataFrame:
        """Invoca `scrape_jobs` com retries e backoff exponencial."""
        target_location = (location or self.settings.location).strip()
        kwargs: dict[str, Any] = {
            "site_name": sites,
            "search_term": term,
            "location": target_location,
            "results_wanted": self.settings.results_wanted,
            "hours_old": self.settings.hours_old,
            "country_indeed": self.settings.country_indeed,
            "linkedin_fetch_description": self.settings.linkedin_fetch_description,
            "verbose": 0,
        }

        if self.settings.is_remote_only_scrape:
            kwargs["is_remote"] = True

        if "google" in sites:
            kwargs["google_search_term"] = self.settings.google_search_term_template.format(
                term=term,
                location=target_location,
            )

        if self.settings.proxies:
            kwargs["proxies"] = self.settings.proxies

        last_exc: Exception | None = None
        for attempt in range(1, self.settings.scrape_max_retries + 1):
            try:
                logger.debug(
                    "Consultando python-jobspy | tentativa={}/{} | termo='{}' | sites={}",
                    attempt,
                    self.settings.scrape_max_retries,
                    term,
                    sites,
                )
                df = scrape_jobs(**kwargs)
                if df is None:
                    return pd.DataFrame()
                return df
            except Exception as exc:
                last_exc = exc
                if attempt >= self.settings.scrape_max_retries:
                    break
                backoff = self.settings.scrape_backoff_base_seconds * (2 ** (attempt - 1))
                jitter = random.uniform(0.5, 2.5)
                wait_time = backoff + jitter
                logger.warning(
                    "Erro no scraping (tentativa {}/{}) para '{}' em {}: {}. "
                    "Nova tentativa em {:.1f}s...",
                    attempt,
                    self.settings.scrape_max_retries,
                    term,
                    sites,
                    exc,
                    wait_time,
                )
                time.sleep(wait_time)

        assert last_exc is not None
        raise last_exc

    def _dataframe_to_listings(
        self,
        df: pd.DataFrame,
        search_term: str,
        *,
        default_location: str | None = None,
    ) -> list[JobListing]:
        """Converte o DataFrame retornado pelo JobSpy em objetos `JobListing`."""
        if df.empty:
            return []

        fallback_location = default_location or self.settings.location
        listings: list[JobListing] = []
        for record in df.to_dict(orient="records"):
            title = _clean_str(record.get("title"))
            job_url = _clean_str(record.get("job_url"))
            job_url_direct = _clean_optional_str(record.get("job_url_direct"))
            if not title or (not job_url and not job_url_direct):
                continue

            site = _clean_str(record.get("site")).lower() or "unknown"
            company = _clean_str(record.get("company")) or "Empresa não informada"
            location = _clean_str(record.get("location")) or fallback_location

            listings.append(
                JobListing(
                    site=site,
                    external_id=_clean_optional_str(record.get("id")),
                    title=title,
                    company=company,
                    location=location,
                    job_url=job_url or (job_url_direct or ""),
                    job_url_direct=job_url_direct,
                    description=_clean_str(record.get("description")),
                    job_type=_clean_optional_str(record.get("job_type")),
                    is_remote=_clean_optional_bool(record.get("is_remote")),
                    date_posted=_clean_date_str(record.get("date_posted")),
                    min_amount=_clean_optional_float(record.get("min_amount")),
                    max_amount=_clean_optional_float(record.get("max_amount")),
                    currency=_clean_optional_str(record.get("currency")),
                    interval=_clean_optional_str(record.get("interval")),
                    search_term=search_term,
                )
            )
        return listings

    def _sleep_with_jitter(self) -> None:
        """Aguarda intervalo aleatório entre requisições para evitar rate-limit."""
        low = self.settings.scrape_min_delay_seconds
        high = self.settings.scrape_max_delay_seconds
        if high <= 0:
            return
        delay = random.uniform(low, high)
        logger.debug("Rate-limit: aguardando {:.2f}s antes da próxima requisição...", delay)
        time.sleep(delay)

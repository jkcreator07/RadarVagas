"""Motor de filtragem de vagas por palavras-chave, empresa, salário e modelo de trabalho."""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field
from enum import StrEnum

from loguru import logger

from src.config import Settings
from src.scraper import JobListing, normalize_text


class WorkModel(StrEnum):
    """Modelo de trabalho inferido para uma vaga."""

    REMOTE = "remote"
    HYBRID = "hybrid"
    ONSITE = "onsite"
    UNKNOWN = "unknown"


@dataclass(slots=True)
class FilterResult:
    """Resultado detalhado da avaliação de uma vaga."""

    accepted: bool
    reason: str
    matched_keywords: list[str] = field(default_factory=list)
    work_model: WorkModel = WorkModel.UNKNOWN


def _compile_keyword_pattern(keyword: str) -> re.Pattern[str]:
    """Compila regex tolerante a acentos e com fronteiras seguras para siglas/linguagens."""
    normalized = normalize_text(keyword)
    escaped = re.escape(normalized)
    # Usa fronteiras alfanuméricas para evitar falsos positivos (ex.: 'go' em 'google'),
    # preservando termos com símbolos como 'c++', 'c#', '.net', 'node.js'.
    prefix = r"(?<![a-z0-9])" if normalized and normalized[0].isalnum() else ""
    suffix = r"(?![a-z0-9])" if normalized and normalized[-1].isalnum() else ""
    return re.compile(f"{prefix}{escaped}{suffix}", flags=re.IGNORECASE)


_REMOTE_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    _compile_keyword_pattern(term)
    for term in (
        "remoto",
        "remota",
        "100% remoto",
        "home office",
        "home-office",
        "teletrabalho",
        "remote",
        "work from home",
        "wfh",
        "anywhere",
    )
)

_HYBRID_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    _compile_keyword_pattern(term)
    for term in (
        "hibrido",
        "hibrida",
        "hybrid",
        "semi-presencial",
        "semipresencial",
    )
)

_ONSITE_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    _compile_keyword_pattern(term)
    for term in (
        "presencial",
        "on-site",
        "onsite",
        "on site",
        "in-person",
        "in person",
    )
)


class JobFilter:
    """Aplica critérios configuráveis para selecionar vagas relevantes."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self._include_patterns: list[tuple[str, re.Pattern[str]]] = [
            (kw, _compile_keyword_pattern(kw)) for kw in settings.keywords_include
        ]
        self._required_patterns: list[tuple[str, re.Pattern[str]]] = [
            (kw, _compile_keyword_pattern(kw)) for kw in settings.keywords_required
        ]
        self._exclude_patterns: list[tuple[str, re.Pattern[str]]] = [
            (kw, _compile_keyword_pattern(kw)) for kw in settings.keywords_exclude
        ]
        self._excluded_companies: list[tuple[str, re.Pattern[str]]] = [
            (comp, _compile_keyword_pattern(comp)) for comp in settings.companies_exclude
        ]
        self._allowed_models: set[str] = set(settings.work_models)

    def detect_work_model(self, job: JobListing) -> WorkModel:
        """Infere o modelo de trabalho (remoto, híbrido, presencial ou desconhecido)."""
        title_loc = normalize_text(f"{job.title} {job.location}")
        description = normalize_text(job.description)

        # Híbrido no título/localização tem prioridade sobre flag genérica is_remote
        if any(p.search(title_loc) for p in _HYBRID_PATTERNS):
            return WorkModel.HYBRID
        if job.is_remote is True or any(p.search(title_loc) for p in _REMOTE_PATTERNS):
            return WorkModel.REMOTE
        if any(p.search(title_loc) for p in _ONSITE_PATTERNS):
            return WorkModel.ONSITE

        if description:
            if any(p.search(description) for p in _HYBRID_PATTERNS):
                return WorkModel.HYBRID
            if any(p.search(description) for p in _REMOTE_PATTERNS):
                return WorkModel.REMOTE
            if any(p.search(description) for p in _ONSITE_PATTERNS):
                return WorkModel.ONSITE

        if job.is_remote is False:
            return WorkModel.ONSITE

        return WorkModel.UNKNOWN

    def evaluate(
        self,
        job: JobListing,
        tracked_keywords: list[str] | None = None,
        required_keywords: list[str] | None = None,
        exclude_keywords: list[str] | None = None,
    ) -> FilterResult:
        """Avalia uma vaga individualmente contra todos os critérios (inclusive dinâmicos do SQLite)."""
        work_model = self.detect_work_model(job)

        # 1. Bloqueio por empresa
        company_norm = normalize_text(job.company)
        for company_raw, pattern in self._excluded_companies:
            if pattern.search(company_norm):
                return FilterResult(
                    accepted=False,
                    reason=f"empresa_bloqueada:{company_raw}",
                    work_model=work_model,
                )

        # 2. Palavras-chave negativas / descarte automático (dinâmicas do banco ou padrão do .env)
        exclude_patterns = (
            [(kw, _compile_keyword_pattern(kw)) for kw in exclude_keywords]
            if exclude_keywords is not None
            else self._exclude_patterns
        )
        title_norm = normalize_text(job.title)
        exclude_corpus = (
            f"{title_norm} {normalize_text(job.description)}"
            if self.settings.exclude_in_description
            else title_norm
        )
        for kw_raw, pattern in exclude_patterns:
            if pattern.search(exclude_corpus):
                return FilterResult(
                    accepted=False,
                    reason=f"palavra_negativa:{kw_raw}",
                    work_model=work_model,
                )

        # 3. Modelo de trabalho (presencial, remoto ou híbrido)
        if not self._is_work_model_allowed(work_model):
            return FilterResult(
                accepted=False,
                reason=f"modelo_nao_permitido:{work_model.value}",
                work_model=work_model,
            )

        # 4. Salário mínimo (só rejeita quando a vaga informa valores abaixo do piso)
        if self.settings.min_salary is not None:
            salary_ceiling = job.max_amount if job.max_amount is not None else job.min_amount
            if salary_ceiling is not None and salary_ceiling < self.settings.min_salary:
                return FilterResult(
                    accepted=False,
                    reason="salario_abaixo_minimo",
                    work_model=work_model,
                )

        # Corpus para palavras-chave positivas/obrigatórias
        positive_corpus = (
            f"{title_norm} {normalize_text(job.description)}"
            if self.settings.filter_match_description
            else title_norm
        )

        matched: list[str] = []

        # 5. Palavras-chave obrigatórias (todas devem aparecer; dinâmicas do banco ou padrão do .env)
        required_patterns = (
            [(kw, _compile_keyword_pattern(kw)) for kw in required_keywords]
            if required_keywords is not None
            else self._required_patterns
        )
        for kw_raw, pattern in required_patterns:
            if not pattern.search(positive_corpus):
                return FilterResult(
                    accepted=False,
                    reason=f"obrigatoria_ausente:{kw_raw}",
                    work_model=work_model,
                )
            matched.append(kw_raw)

        # 6. Palavras-chave positivas fixas do .env (pelo menos uma deve casar, se configuradas)
        if self._include_patterns:
            include_hits = [
                kw_raw for kw_raw, pattern in self._include_patterns if pattern.search(positive_corpus)
            ]
            if not include_hits:
                return FilterResult(
                    accepted=False,
                    reason="sem_palavra_positiva",
                    work_model=work_model,
                )
            for kw in include_hits:
                if kw not in matched:
                    matched.append(kw)

        # 7. Destaca quais palavras-chave monitoradas pelo usuário apareceram na vaga
        if tracked_keywords:
            for kw in tracked_keywords:
                if kw not in matched and _compile_keyword_pattern(kw).search(positive_corpus):
                    matched.append(kw)
        if not matched and job.search_term:
            matched.append(job.search_term)

        return FilterResult(
            accepted=True,
            reason="aprovada",
            matched_keywords=matched,
            work_model=work_model,
        )

    def filter_jobs(
        self,
        jobs: list[JobListing],
        tracked_keywords: list[str] | None = None,
        required_keywords: list[str] | None = None,
        exclude_keywords: list[str] | None = None,
    ) -> tuple[list[tuple[JobListing, FilterResult]], dict[str, int]]:
        """Filtra uma lista de vagas e retorna aprovadas + estatísticas de descarte."""
        approved: list[tuple[JobListing, FilterResult]] = []
        rejection_stats: Counter[str] = Counter()

        for job in jobs:
            result = self.evaluate(
                job,
                tracked_keywords=tracked_keywords,
                required_keywords=required_keywords,
                exclude_keywords=exclude_keywords,
            )
            if result.accepted:
                approved.append((job, result))
            else:
                rejection_stats[result.reason] += 1

        logger.info(
            "Filtragem concluída | analisadas={} | aprovadas={} | descartadas={}",
            len(jobs),
            len(approved),
            len(jobs) - len(approved),
        )
        if rejection_stats:
            top_reasons = dict(rejection_stats.most_common(5))
            logger.debug("Principais motivos de descarte: {}", top_reasons)

        return approved, dict(rejection_stats)

    def _is_work_model_allowed(self, model: WorkModel) -> bool:
        if "any" in self._allowed_models:
            return True
        if model == WorkModel.UNKNOWN:
            # Quando o usuário permite todos os 3 modelos, não descartamos vagas sem indicação explícita
            return {"remote", "hybrid", "onsite"}.issubset(self._allowed_models)
        return model.value in self._allowed_models

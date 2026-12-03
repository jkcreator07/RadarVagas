"""Persistência multiusuário (SQLite3 nativo ou PostgreSQL/Neon) com deduplicação por usuário."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Iterator

from loguru import logger

from src.filter import FilterResult
from src.scraper import JobListing, are_jobs_equivalent, normalize_text

MAX_SEND_RETRIES = 3
VALID_RULE_TYPES: frozenset[str] = frozenset({"required", "exclude"})
PG_SCHEMA = "job_alert_bot"


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


CITY_STORAGE_SEP = " | "


@dataclass(slots=True)
class UserProfile:
    """Perfil persistente de um usuário do bot no WhatsApp."""

    user_id: str
    reply_jid: str
    display_name: str
    location: str
    work_models: list[str]
    active: bool
    step: str
    created_at: str
    updated_at: str

    @property
    def locations(self) -> list[str]:
        """Retorna a lista de cidades monitoradas pelo usuário."""
        parts = [p.strip() for p in (self.location or "").split("|") if p.strip()]
        return parts or ["Fortaleza, CE"]

    @property
    def locations_display(self) -> str:
        return " | ".join(self.locations)


@dataclass(slots=True)
class UserSentSnapshot:
    """Cache em memória das vagas já enviadas para um usuário (1 consulta por ciclo)."""

    sent_dedup_keys: set[str] = field(default_factory=set)
    sent_url_keys: set[str] = field(default_factory=set)
    sent_fingerprints: set[str] = field(default_factory=set)
    sent_title_company: list[tuple[str, str]] = field(default_factory=list)
    exhausted_dedup_keys: set[str] = field(default_factory=set)

    def is_duplicate(self, job: JobListing) -> bool:
        if job.dedup_key in self.sent_dedup_keys or job.dedup_key in self.exhausted_dedup_keys:
            return True
        if job.dedup_key in self.sent_url_keys:
            return True
        if job.direct_url_key and job.direct_url_key in self.sent_url_keys:
            return True
        if job.fingerprint and job.fingerprint in self.sent_fingerprints:
            return True
        for title, company in self.sent_title_company:
            if are_jobs_equivalent(job.title, job.company, title, company):
                return True
        return False

    def remember(self, job: JobListing) -> None:
        self.sent_dedup_keys.add(job.dedup_key)
        self.sent_url_keys.add(job.dedup_key)
        if job.direct_url_key:
            self.sent_url_keys.add(job.direct_url_key)
        if job.fingerprint:
            self.sent_fingerprints.add(job.fingerprint)
        self.sent_title_company.append((job.title, job.company))


class JobDatabase:
    """Gerenciador de persistência multiusuário (SQLite local ou PostgreSQL na nuvem/Render)."""

    def __init__(self, db_path: Path, database_url: str | None = None) -> None:
        self.db_path = db_path
        self.database_url = (database_url or "").strip() or None
        self._is_postgres = bool(self.database_url)
        self._pg_lock = threading.RLock()
        self._pg_conn: Any = None
        self._pg_last_used: float = 0.0
        if not self._is_postgres:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)

    def _q(self, sql: str) -> str:
        """Converte placeholders `?` (SQLite) para `%s` (psycopg/PostgreSQL)."""
        return sql.replace("?", "%s") if self._is_postgres else sql

    def _open_pg_connection(self, *, set_search_path: bool = True) -> Any:
        import psycopg
        from psycopg.rows import dict_row

        assert self.database_url is not None
        kwargs: dict[str, Any] = {
            "row_factory": dict_row,
            "connect_timeout": 15,
            "keepalives": 1,
            "keepalives_idle": 30,
            "keepalives_interval": 10,
            "keepalives_count": 3,
        }
        if set_search_path:
            kwargs["options"] = f"-c search_path={PG_SCHEMA},public"
        return psycopg.connect(self.database_url, **kwargs)

    def _get_live_pg_connection(self) -> Any:
        """Reutiliza a conexão PostgreSQL aberta e só valida com SELECT 1 após inatividade."""
        now = time.monotonic()
        if self._pg_conn is not None and not self._pg_conn.closed:
            if (now - self._pg_last_used) < 45.0:
                return self._pg_conn
            try:
                self._pg_conn.execute("SELECT 1")
                self._pg_last_used = now
                return self._pg_conn
            except Exception:
                try:
                    self._pg_conn.close()
                except Exception:
                    pass
                self._pg_conn = None

        self._pg_conn = self._open_pg_connection(set_search_path=True)
        self._pg_last_used = now
        return self._pg_conn

    def close(self) -> None:
        """Fecha a conexão PostgreSQL persistente ao encerrar o bot."""
        with self._pg_lock:
            if self._pg_conn is not None:
                try:
                    self._pg_conn.close()
                except Exception:
                    pass
                self._pg_conn = None

    @contextmanager
    def _connect(self) -> Iterator[Any]:
        if self._is_postgres:
            with self._pg_lock:
                conn = self._get_live_pg_connection()
                try:
                    yield conn
                    conn.commit()
                    self._pg_last_used = time.monotonic()
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        try:
                            conn.close()
                        except Exception:
                            pass
                        self._pg_conn = None
                    raise
        else:
            conn = sqlite3.connect(str(self.db_path), timeout=30.0)
            conn.row_factory = sqlite3.Row
            try:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("PRAGMA synchronous=NORMAL;")
                conn.execute("PRAGMA foreign_keys=ON;")
                yield conn
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    def init_db(self) -> None:
        """Cria tabelas multiusuário e índices necessários (SQLite e PostgreSQL)."""
        if self._is_postgres:
            self._init_postgres()
            logger.info("Banco de dados PostgreSQL multiusuário inicializado (schema='{}').", PG_SCHEMA)
        else:
            self._init_sqlite()
            logger.info("Banco de dados SQLite multiusuário inicializado em '{}'", self.db_path)

    def _init_sqlite(self) -> None:
        with self._connect() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    reply_jid TEXT NOT NULL,
                    display_name TEXT NOT NULL DEFAULT '',
                    location TEXT NOT NULL DEFAULT 'Fortaleza, CE',
                    work_models TEXT NOT NULL DEFAULT 'remote,hybrid,onsite',
                    active INTEGER NOT NULL DEFAULT 1,
                    step TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS user_keywords (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id TEXT NOT NULL,
                    term TEXT NOT NULL,
                    term_norm TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE (user_id, term_norm),
                    FOREIGN KEY (user_id) REFERENCES users (user_id) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_user_keywords_user ON user_keywords (user_id);

                CREATE TABLE IF NOT EXISTS user_filter_rules (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id TEXT NOT NULL,
                    rule_type TEXT NOT NULL CHECK (rule_type IN ('required', 'exclude')),
                    term TEXT NOT NULL,
                    term_norm TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    UNIQUE (user_id, rule_type, term_norm),
                    FOREIGN KEY (user_id) REFERENCES users (user_id) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_user_filter_rules_user ON user_filter_rules (user_id, rule_type);

                CREATE TABLE IF NOT EXISTS user_sent_jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id TEXT NOT NULL,
                    dedup_key TEXT NOT NULL,
                    direct_url_key TEXT,
                    fingerprint TEXT,
                    external_id TEXT,
                    site TEXT NOT NULL,
                    title TEXT NOT NULL,
                    company TEXT NOT NULL,
                    location TEXT NOT NULL,
                    job_url TEXT NOT NULL,
                    work_model TEXT NOT NULL DEFAULT 'unknown',
                    job_type TEXT,
                    salary TEXT,
                    date_posted TEXT,
                    search_term TEXT,
                    matched_keywords TEXT NOT NULL DEFAULT '[]',
                    status TEXT NOT NULL DEFAULT 'pending',
                    retry_count INTEGER NOT NULL DEFAULT 0,
                    error_message TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    sent_at TEXT,
                    UNIQUE (user_id, dedup_key),
                    FOREIGN KEY (user_id) REFERENCES users (user_id) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_user_sent_jobs_user_status ON user_sent_jobs (user_id, status);
                CREATE INDEX IF NOT EXISTS idx_user_sent_jobs_fingerprint ON user_sent_jobs (user_id, fingerprint);

                CREATE TABLE IF NOT EXISTS runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    total_scraped INTEGER NOT NULL DEFAULT 0,
                    total_approved INTEGER NOT NULL DEFAULT 0,
                    total_new INTEGER NOT NULL DEFAULT 0,
                    total_sent INTEGER NOT NULL DEFAULT 0,
                    total_failed INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL DEFAULT 'running',
                    details TEXT
                );

                CREATE TABLE IF NOT EXISTS bot_state (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS banned_users (
                    user_id TEXT PRIMARY KEY,
                    raw_number TEXT NOT NULL DEFAULT '',
                    reason TEXT NOT NULL DEFAULT '',
                    banned_at TEXT NOT NULL
                );
                """
            )

    def _init_postgres(self) -> None:
        with self._pg_lock:
            bootstrap_conn = self._open_pg_connection(set_search_path=False)
            try:
                bootstrap_conn.execute(f"CREATE SCHEMA IF NOT EXISTS {PG_SCHEMA}")
                bootstrap_conn.commit()
            finally:
                bootstrap_conn.close()

        statements = (
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id TEXT PRIMARY KEY,
                reply_jid TEXT NOT NULL,
                display_name TEXT NOT NULL DEFAULT '',
                location TEXT NOT NULL DEFAULT 'Fortaleza, CE',
                work_models TEXT NOT NULL DEFAULT 'remote,hybrid,onsite',
                active INTEGER NOT NULL DEFAULT 1,
                step TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS user_keywords (
                id SERIAL PRIMARY KEY,
                user_id TEXT NOT NULL REFERENCES users (user_id) ON DELETE CASCADE,
                term TEXT NOT NULL,
                term_norm TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE (user_id, term_norm)
            )
            """,
            "CREATE INDEX IF NOT EXISTS idx_user_keywords_user ON user_keywords (user_id)",
            """
            CREATE TABLE IF NOT EXISTS user_filter_rules (
                id SERIAL PRIMARY KEY,
                user_id TEXT NOT NULL REFERENCES users (user_id) ON DELETE CASCADE,
                rule_type TEXT NOT NULL CHECK (rule_type IN ('required', 'exclude')),
                term TEXT NOT NULL,
                term_norm TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE (user_id, rule_type, term_norm)
            )
            """,
            "CREATE INDEX IF NOT EXISTS idx_user_filter_rules_user ON user_filter_rules (user_id, rule_type)",
            """
            CREATE TABLE IF NOT EXISTS user_sent_jobs (
                id SERIAL PRIMARY KEY,
                user_id TEXT NOT NULL REFERENCES users (user_id) ON DELETE CASCADE,
                dedup_key TEXT NOT NULL,
                direct_url_key TEXT,
                fingerprint TEXT,
                external_id TEXT,
                site TEXT NOT NULL,
                title TEXT NOT NULL,
                company TEXT NOT NULL,
                location TEXT NOT NULL,
                job_url TEXT NOT NULL,
                work_model TEXT NOT NULL DEFAULT 'unknown',
                job_type TEXT,
                salary TEXT,
                date_posted TEXT,
                search_term TEXT,
                matched_keywords TEXT NOT NULL DEFAULT '[]',
                status TEXT NOT NULL DEFAULT 'pending',
                retry_count INTEGER NOT NULL DEFAULT 0,
                error_message TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                sent_at TEXT,
                UNIQUE (user_id, dedup_key)
            )
            """,
            "CREATE INDEX IF NOT EXISTS idx_user_sent_jobs_user_status ON user_sent_jobs (user_id, status)",
            "CREATE INDEX IF NOT EXISTS idx_user_sent_jobs_fingerprint ON user_sent_jobs (user_id, fingerprint)",
            """
            CREATE TABLE IF NOT EXISTS runs (
                id SERIAL PRIMARY KEY,
                started_at TEXT NOT NULL,
                finished_at TEXT,
                total_scraped INTEGER NOT NULL DEFAULT 0,
                total_approved INTEGER NOT NULL DEFAULT 0,
                total_new INTEGER NOT NULL DEFAULT 0,
                total_sent INTEGER NOT NULL DEFAULT 0,
                total_failed INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'running',
                details TEXT
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS bot_state (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS banned_users (
                user_id TEXT PRIMARY KEY,
                raw_number TEXT NOT NULL DEFAULT '',
                reason TEXT NOT NULL DEFAULT '',
                banned_at TEXT NOT NULL
            )
            """,
        )
        with self._connect() as conn:
            for stmt in statements:
                conn.execute(stmt)

    # ------------------------------------------------------------------
    # Migração automática transparente de bancos legados (versão 1 usuário)
    # ------------------------------------------------------------------
    def _table_exists(self, conn: Any, table_name: str) -> bool:
        if self._is_postgres:
            row = conn.execute(
                """
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = %s AND table_name = %s
                LIMIT 1
                """,
                (PG_SCHEMA, table_name),
            ).fetchone()
            return row is not None
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ? LIMIT 1",
            (table_name,),
        ).fetchone()
        return row is not None

    def migrate_legacy_single_user(
        self,
        *,
        owner_id: str,
        owner_reply_jid: str,
        default_location: str,
        default_work_models: list[str],
    ) -> bool:
        """Migra dados antigos (keywords/filter_rules/jobs) para o usuário dono sem perder histórico."""
        if self.get_state("legacy_migrated_v2") == "true":
            return False

        now = _utc_now_iso()
        migrated_any = False
        with self._connect() as conn:
            has_legacy_kw = self._table_exists(conn, "keywords")
            has_legacy_rules = self._table_exists(conn, "filter_rules")
            has_legacy_jobs = self._table_exists(conn, "jobs")

            if not (has_legacy_kw or has_legacy_rules or has_legacy_jobs):
                self._set_state_in_conn(conn, "legacy_migrated_v2", "true")
                return False

            # Garante que o usuário dono exista
            conn.execute(
                self._q(
                    """
                    INSERT INTO users (user_id, reply_jid, display_name, location, work_models, active, step, created_at, updated_at)
                    VALUES (?, ?, '', ?, ?, 1, '', ?, ?)
                    ON CONFLICT(user_id) DO NOTHING
                    """
                ),
                (owner_id, owner_reply_jid, default_location, ",".join(default_work_models), now, now),
            )

            if has_legacy_kw:
                for row in conn.execute("SELECT term, term_norm, created_at FROM keywords").fetchall():
                    conn.execute(
                        self._q(
                            """
                            INSERT INTO user_keywords (user_id, term, term_norm, created_at)
                            VALUES (?, ?, ?, ?)
                            ON CONFLICT(user_id, term_norm) DO NOTHING
                            """
                        ),
                        (owner_id, row["term"], row["term_norm"], row["created_at"] or now),
                    )
                    migrated_any = True

            if has_legacy_rules:
                for row in conn.execute(
                    "SELECT rule_type, term, term_norm, created_at FROM filter_rules"
                ).fetchall():
                    conn.execute(
                        self._q(
                            """
                            INSERT INTO user_filter_rules (user_id, rule_type, term, term_norm, created_at)
                            VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT(user_id, rule_type, term_norm) DO NOTHING
                            """
                        ),
                        (
                            owner_id,
                            row["rule_type"],
                            row["term"],
                            row["term_norm"],
                            row["created_at"] or now,
                        ),
                    )
                    migrated_any = True

            if has_legacy_jobs:
                for row in conn.execute("SELECT * FROM jobs").fetchall():
                    row_dict = dict(row)
                    conn.execute(
                        self._q(
                            """
                            INSERT INTO user_sent_jobs (
                                user_id, dedup_key, direct_url_key, fingerprint, external_id,
                                site, title, company, location, job_url, work_model, job_type,
                                salary, date_posted, search_term, matched_keywords, status,
                                retry_count, error_message, created_at, updated_at, sent_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(user_id, dedup_key) DO NOTHING
                            """
                        ),
                        (
                            owner_id,
                            row_dict.get("dedup_key"),
                            row_dict.get("direct_url_key"),
                            row_dict.get("fingerprint"),
                            row_dict.get("external_id"),
                            row_dict.get("site"),
                            row_dict.get("title"),
                            row_dict.get("company"),
                            row_dict.get("location"),
                            row_dict.get("job_url"),
                            row_dict.get("work_model", "unknown"),
                            row_dict.get("job_type"),
                            row_dict.get("salary"),
                            row_dict.get("date_posted"),
                            row_dict.get("search_term"),
                            row_dict.get("matched_keywords", "[]"),
                            row_dict.get("status", "sent"),
                            int(row_dict.get("retry_count") or 0),
                            row_dict.get("error_message"),
                            row_dict.get("created_at") or now,
                            row_dict.get("updated_at") or now,
                            row_dict.get("sent_at"),
                        ),
                    )
                    migrated_any = True

            self._set_state_in_conn(conn, "legacy_migrated_v2", "true")

        if migrated_any:
            logger.info("Dados legados migrados com sucesso para o usuário '{}'.", owner_id)
        return migrated_any

    # ------------------------------------------------------------------
    # Gestão de Usuários (Multi-tenant)
    # ------------------------------------------------------------------
    @staticmethod
    def _row_to_user(row: Any) -> UserProfile:
        models = [m.strip() for m in str(row["work_models"] or "").split(",") if m.strip()]
        return UserProfile(
            user_id=str(row["user_id"]),
            reply_jid=str(row["reply_jid"]),
            display_name=str(row["display_name"] or ""),
            location=str(row["location"] or "Fortaleza, CE"),
            work_models=models or ["remote", "hybrid", "onsite"],
            active=bool(row["active"]),
            step=str(row["step"] or ""),
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
        )

    def get_or_create_user(
        self,
        *,
        user_id: str,
        reply_jid: str,
        display_name: str = "",
        default_location: str = "Fortaleza, CE",
        default_work_models: list[str] | None = None,
    ) -> tuple[UserProfile, bool]:
        """Obtém um usuário existente (atualizando reply_jid/nome) ou cria novo cadastro."""
        now = _utc_now_iso()
        models_csv = ",".join(default_work_models or ["remote", "hybrid", "onsite"])

        with self._connect() as conn:
            row = conn.execute(
                self._q("SELECT * FROM users WHERE user_id = ? LIMIT 1"),
                (user_id,),
            ).fetchone()

            if row is not None:
                clean_name = display_name.strip() or str(row["display_name"] or "")
                if str(row["reply_jid"]) != reply_jid or clean_name != str(row["display_name"] or ""):
                    conn.execute(
                        self._q(
                            """
                            UPDATE users
                            SET reply_jid = ?, display_name = ?, updated_at = ?
                            WHERE user_id = ?
                            """
                        ),
                        (reply_jid, clean_name, now, user_id),
                    )
                    row = conn.execute(
                        self._q("SELECT * FROM users WHERE user_id = ? LIMIT 1"),
                        (user_id,),
                    ).fetchone()
                return self._row_to_user(row), False

            conn.execute(
                self._q(
                    """
                    INSERT INTO users (
                        user_id, reply_jid, display_name, location, work_models,
                        active, step, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, 1, 'onboarding', ?, ?)
                    """
                ),
                (user_id, reply_jid, display_name.strip(), default_location, models_csv, now, now),
            )
            created = conn.execute(
                self._q("SELECT * FROM users WHERE user_id = ? LIMIT 1"),
                (user_id,),
            ).fetchone()
            return self._row_to_user(created), True

    def get_user(self, user_id: str) -> UserProfile | None:
        with self._connect() as conn:
            row = conn.execute(
                self._q("SELECT * FROM users WHERE user_id = ? LIMIT 1"),
                (user_id,),
            ).fetchone()
        return self._row_to_user(row) if row is not None else None

    def list_active_users(self) -> list[UserProfile]:
        """Lista todos os usuários ativos (`active = 1`) ordenados por cadastro."""
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM users WHERE active = 1 ORDER BY created_at ASC"
            ).fetchall()
        return [self._row_to_user(r) for r in rows]

    def list_all_users_summary(self) -> list[dict[str, Any]]:
        """Retorna resumo detalhado de todos os usuários cadastrados para o painel admin."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT
                    u.user_id,
                    u.reply_jid,
                    u.display_name,
                    u.location,
                    u.active,
                    u.created_at,
                    (SELECT COUNT(*) FROM user_keywords k WHERE k.user_id = u.user_id) AS kw_count,
                    (SELECT COUNT(*) FROM user_sent_jobs j WHERE j.user_id = u.user_id AND j.status = 'sent') AS sent_count
                FROM users u
                ORDER BY u.created_at ASC
                """
            ).fetchall()
        return [dict(r) for r in rows]

    def is_user_banned(self, user_id: str) -> bool:
        with self._connect() as conn:
            row = conn.execute(
                self._q("SELECT 1 FROM banned_users WHERE user_id = ? LIMIT 1"),
                (user_id,),
            ).fetchone()
        return row is not None

    def ban_and_expel_user(
        self,
        user_id: str,
        *,
        raw_number: str = "",
        reason: str = "Expulso pelo administrador",
    ) -> bool:
        """Expulsa o usuário (remove cadastro, palavras-chave e alertas) e bloqueia reentrada.

        Retorna True se o usuário estava cadastrado anteriormente.
        """
        now = _utc_now_iso()
        with self._connect() as conn:
            existed = conn.execute(
                self._q("SELECT reply_jid FROM users WHERE user_id = ? LIMIT 1"),
                (user_id,),
            ).fetchone()
            display_num = raw_number.strip() or (
                str(existed["reply_jid"]).split("@", 1)[0] if existed is not None else user_id
            )
            conn.execute(self._q("DELETE FROM users WHERE user_id = ?"), (user_id,))
            conn.execute(
                self._q(
                    """
                    INSERT INTO banned_users (user_id, raw_number, reason, banned_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(user_id) DO UPDATE SET
                        raw_number = excluded.raw_number,
                        reason = excluded.reason,
                        banned_at = excluded.banned_at
                    """
                ),
                (user_id, display_num, reason, now),
            )
        return existed is not None

    def unban_user(self, user_id: str) -> bool:
        """Remove o bloqueio de um número expulso; retorna True se estava banido."""
        with self._connect() as conn:
            cursor = conn.execute(
                self._q("DELETE FROM banned_users WHERE user_id = ?"),
                (user_id,),
            )
            return int(cursor.rowcount or 0) > 0

    def list_banned_users(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT user_id, raw_number, reason, banned_at FROM banned_users ORDER BY banned_at DESC"
            ).fetchall()
        return [dict(r) for r in rows]

    def set_user_step(self, user_id: str, step: str) -> None:
        with self._connect() as conn:
            conn.execute(
                self._q("UPDATE users SET step = ?, updated_at = ? WHERE user_id = ?"),
                (step, _utc_now_iso(), user_id),
            )

    def set_user_active(self, user_id: str, active: bool) -> None:
        with self._connect() as conn:
            conn.execute(
                self._q("UPDATE users SET active = ?, updated_at = ? WHERE user_id = ?"),
                (1 if active else 0, _utc_now_iso(), user_id),
            )

    def set_user_location(self, user_id: str, location: str) -> None:
        with self._connect() as conn:
            conn.execute(
                self._q("UPDATE users SET location = ?, updated_at = ? WHERE user_id = ?"),
                (location.strip(), _utc_now_iso(), user_id),
            )

    def get_user_locations(self, user_id: str) -> list[str]:
        user = self.get_user(user_id)
        return user.locations if user is not None else []

    def add_user_locations(
        self,
        user_id: str,
        cities: list[str],
        *,
        max_cities: int = 5,
    ) -> tuple[list[str], list[str], list[str], bool]:
        """Adiciona cidades à lista do usuário.

        Retorna `(adicionadas, ja_existentes, lista_final, limite_atingido)`.
        """
        current = self.get_user_locations(user_id)
        existing_map = {normalize_text(c): c for c in current}
        added: list[str] = []
        existing: list[str] = []
        limit_hit = False

        for raw in cities:
            clean = raw.strip()
            norm = normalize_text(clean)
            if not norm:
                continue
            if norm in existing_map:
                existing.append(existing_map[norm])
                continue
            if len(current) >= max_cities:
                limit_hit = True
                continue
            current.append(clean)
            existing_map[norm] = clean
            added.append(clean)

        if added:
            self.set_user_location(user_id, CITY_STORAGE_SEP.join(current))
        return added, existing, current, limit_hit

    def replace_user_locations(
        self,
        user_id: str,
        cities: list[str],
        *,
        max_cities: int = 5,
    ) -> tuple[list[str], bool]:
        """Substitui todas as cidades do usuário respeitando o limite."""
        saved: list[str] = []
        seen: set[str] = set()
        limit_hit = False

        for raw in cities:
            clean = raw.strip()
            norm = normalize_text(clean)
            if not norm or norm in seen:
                continue
            if len(saved) >= max_cities:
                limit_hit = True
                continue
            seen.add(norm)
            saved.append(clean)

        if saved:
            self.set_user_location(user_id, CITY_STORAGE_SEP.join(saved))
        return saved, limit_hit

    def remove_user_locations(
        self,
        user_id: str,
        cities: list[str],
    ) -> tuple[list[str], list[str], list[str]]:
        """Remove cidades da lista do usuário (mantém ao menos 1 se tentar remover a última).

        Retorna `(removidas, nao_encontradas, restantes)`.
        """
        current = self.get_user_locations(user_id)
        to_remove_norms = {normalize_text(c) for c in cities if normalize_text(c)}
        removed: list[str] = []
        remaining: list[str] = []
        found_norms: set[str] = set()

        for city in current:
            norm = normalize_text(city)
            if norm in to_remove_norms:
                removed.append(city)
                found_norms.add(norm)
            else:
                remaining.append(city)

        not_found = [c.strip() for c in cities if normalize_text(c) and normalize_text(c) not in found_norms]

        # Nunca deixa o usuário sem nenhuma cidade — se removeu tudo, não aplica
        if removed and remaining:
            self.set_user_location(user_id, CITY_STORAGE_SEP.join(remaining))
        elif removed and not remaining:
            # Mantém a lista original intacta e sinaliza via remaining=[]
            return [], not_found, current

        return removed, not_found, remaining

    # ------------------------------------------------------------------
    # Palavras-chave e regras por usuário
    # ------------------------------------------------------------------
    def get_user_keywords(self, user_id: str) -> list[str]:
        with self._connect() as conn:
            rows = conn.execute(
                self._q("SELECT term FROM user_keywords WHERE user_id = ? ORDER BY id ASC"),
                (user_id,),
            ).fetchall()
        return [str(r["term"]) for r in rows]

    def add_user_keywords(
        self,
        user_id: str,
        terms: list[str],
        *,
        max_keywords: int = 10,
    ) -> tuple[list[str], list[str], bool]:
        """Adiciona palavras-chave para um usuário respeitando o limite.

        Retorna `(adicionadas, ja_existentes, limite_atingido)`.
        """
        added: list[str] = []
        existing: list[str] = []
        limit_hit = False
        now = _utc_now_iso()

        with self._connect() as conn:
            current_rows = conn.execute(
                self._q("SELECT term, term_norm FROM user_keywords WHERE user_id = ?"),
                (user_id,),
            ).fetchall()
            existing_map = {str(r["term_norm"]): str(r["term"]) for r in current_rows}
            current_count = len(existing_map)

            for raw in terms:
                clean = raw.strip()
                norm = normalize_text(clean)
                if not norm:
                    continue
                if norm in existing_map:
                    existing.append(existing_map[norm])
                    continue
                if current_count >= max_keywords:
                    limit_hit = True
                    continue
                conn.execute(
                    self._q(
                        """
                        INSERT INTO user_keywords (user_id, term, term_norm, created_at)
                        VALUES (?, ?, ?, ?)
                        """
                    ),
                    (user_id, clean, norm, now),
                )
                existing_map[norm] = clean
                current_count += 1
                added.append(clean)

        return added, existing, limit_hit

    def replace_user_keywords(
        self,
        user_id: str,
        terms: list[str],
        *,
        max_keywords: int = 10,
    ) -> tuple[list[str], bool]:
        now = _utc_now_iso()
        saved: list[str] = []
        seen_norms: set[str] = set()
        limit_hit = False

        with self._connect() as conn:
            conn.execute(self._q("DELETE FROM user_keywords WHERE user_id = ?"), (user_id,))
            for raw in terms:
                clean = raw.strip()
                norm = normalize_text(clean)
                if not norm or norm in seen_norms:
                    continue
                if len(saved) >= max_keywords:
                    limit_hit = True
                    continue
                seen_norms.add(norm)
                conn.execute(
                    self._q(
                        """
                        INSERT INTO user_keywords (user_id, term, term_norm, created_at)
                        VALUES (?, ?, ?, ?)
                        """
                    ),
                    (user_id, clean, norm, now),
                )
                saved.append(clean)

        return saved, limit_hit

    def remove_user_keywords(self, user_id: str, terms: list[str]) -> tuple[list[str], list[str]]:
        removed: list[str] = []
        not_found: list[str] = []

        with self._connect() as conn:
            for raw in terms:
                clean = raw.strip()
                norm = normalize_text(clean)
                if not norm:
                    continue
                row = conn.execute(
                    self._q(
                        "SELECT id, term FROM user_keywords WHERE user_id = ? AND term_norm = ? LIMIT 1"
                    ),
                    (user_id, norm),
                ).fetchone()
                if row is None:
                    not_found.append(clean)
                    continue
                conn.execute(self._q("DELETE FROM user_keywords WHERE id = ?"), (row["id"],))
                removed.append(str(row["term"]))

        return removed, not_found

    def clear_user_keywords(self, user_id: str) -> int:
        with self._connect() as conn:
            cursor = conn.execute(
                self._q("DELETE FROM user_keywords WHERE user_id = ?"),
                (user_id,),
            )
            return int(cursor.rowcount or 0)

    @staticmethod
    def _validate_rule_type(rule_type: str) -> str:
        normalized = rule_type.strip().lower()
        if normalized not in VALID_RULE_TYPES:
            raise ValueError(
                f"Tipo de regra inválido: {rule_type!r}. Permitidos: {sorted(VALID_RULE_TYPES)}"
            )
        return normalized

    def get_user_filter_rules(self, user_id: str, rule_type: str) -> list[str]:
        rtype = self._validate_rule_type(rule_type)
        with self._connect() as conn:
            rows = conn.execute(
                self._q(
                    """
                    SELECT term FROM user_filter_rules
                    WHERE user_id = ? AND rule_type = ?
                    ORDER BY id ASC
                    """
                ),
                (user_id, rtype),
            ).fetchall()
        return [str(r["term"]) for r in rows]

    def add_user_filter_rules(
        self,
        user_id: str,
        rule_type: str,
        terms: list[str],
    ) -> tuple[list[str], list[str]]:
        rtype = self._validate_rule_type(rule_type)
        added: list[str] = []
        existing: list[str] = []
        now = _utc_now_iso()

        with self._connect() as conn:
            for raw in terms:
                clean = raw.strip()
                norm = normalize_text(clean)
                if not norm:
                    continue
                row = conn.execute(
                    self._q(
                        """
                        SELECT term FROM user_filter_rules
                        WHERE user_id = ? AND rule_type = ? AND term_norm = ?
                        LIMIT 1
                        """
                    ),
                    (user_id, rtype, norm),
                ).fetchone()
                if row is not None:
                    existing.append(str(row["term"]))
                    continue
                conn.execute(
                    self._q(
                        """
                        INSERT INTO user_filter_rules (user_id, rule_type, term, term_norm, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        """
                    ),
                    (user_id, rtype, clean, norm, now),
                )
                added.append(clean)

        return added, existing

    def replace_user_filter_rules(
        self,
        user_id: str,
        rule_type: str,
        terms: list[str],
    ) -> list[str]:
        rtype = self._validate_rule_type(rule_type)
        now = _utc_now_iso()
        saved: list[str] = []
        seen_norms: set[str] = set()

        with self._connect() as conn:
            conn.execute(
                self._q("DELETE FROM user_filter_rules WHERE user_id = ? AND rule_type = ?"),
                (user_id, rtype),
            )
            for raw in terms:
                clean = raw.strip()
                norm = normalize_text(clean)
                if not norm or norm in seen_norms:
                    continue
                seen_norms.add(norm)
                conn.execute(
                    self._q(
                        """
                        INSERT INTO user_filter_rules (user_id, rule_type, term, term_norm, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        """
                    ),
                    (user_id, rtype, clean, norm, now),
                )
                saved.append(clean)

        return saved

    def remove_user_filter_rules(
        self,
        user_id: str,
        rule_type: str,
        terms: list[str],
    ) -> tuple[list[str], list[str]]:
        rtype = self._validate_rule_type(rule_type)
        removed: list[str] = []
        not_found: list[str] = []

        with self._connect() as conn:
            for raw in terms:
                clean = raw.strip()
                norm = normalize_text(clean)
                if not norm:
                    continue
                row = conn.execute(
                    self._q(
                        """
                        SELECT id, term FROM user_filter_rules
                        WHERE user_id = ? AND rule_type = ? AND term_norm = ?
                        LIMIT 1
                        """
                    ),
                    (user_id, rtype, norm),
                ).fetchone()
                if row is None:
                    not_found.append(clean)
                    continue
                conn.execute(self._q("DELETE FROM user_filter_rules WHERE id = ?"), (row["id"],))
                removed.append(str(row["term"]))

        return removed, not_found

    def clear_user_filter_rules(self, user_id: str, rule_type: str) -> int:
        rtype = self._validate_rule_type(rule_type)
        with self._connect() as conn:
            cursor = conn.execute(
                self._q("DELETE FROM user_filter_rules WHERE user_id = ? AND rule_type = ?"),
                (user_id, rtype),
            )
            return int(cursor.rowcount or 0)

    def get_user_criteria(self, user_id: str) -> dict[str, list[str]]:
        """Carrega todas as 3 listas do usuário em uma única conexão."""
        with self._connect() as conn:
            kw_rows = conn.execute(
                self._q("SELECT term FROM user_keywords WHERE user_id = ? ORDER BY id ASC"),
                (user_id,),
            ).fetchall()
            rule_rows = conn.execute(
                self._q(
                    """
                    SELECT rule_type, term FROM user_filter_rules
                    WHERE user_id = ?
                    ORDER BY id ASC
                    """
                ),
                (user_id,),
            ).fetchall()

        required: list[str] = []
        exclude: list[str] = []
        for r in rule_rows:
            if r["rule_type"] == "required":
                required.append(str(r["term"]))
            elif r["rule_type"] == "exclude":
                exclude.append(str(r["term"]))

        return {
            "search": [str(r["term"]) for r in kw_rows],
            "required": required,
            "exclude": exclude,
        }

    # ------------------------------------------------------------------
    # Deduplicação rápida e registro de vagas por usuário
    # ------------------------------------------------------------------
    def get_user_sent_snapshot(self, user_id: str) -> UserSentSnapshot:
        """Carrega todo o histórico de deduplicação do usuário em 1 única consulta."""
        snapshot = UserSentSnapshot()
        with self._connect() as conn:
            rows = conn.execute(
                self._q(
                    """
                    SELECT dedup_key, direct_url_key, fingerprint, title, company, status, retry_count
                    FROM user_sent_jobs
                    WHERE user_id = ?
                    ORDER BY id DESC
                    LIMIT 3000
                    """
                ),
                (user_id,),
            ).fetchall()

        for r in rows:
            status = str(r["status"])
            dkey = str(r["dedup_key"])
            if status == "sent":
                snapshot.sent_dedup_keys.add(dkey)
                snapshot.sent_url_keys.add(dkey)
                if r["direct_url_key"]:
                    snapshot.sent_url_keys.add(str(r["direct_url_key"]))
                if r["fingerprint"]:
                    snapshot.sent_fingerprints.add(str(r["fingerprint"]))
                snapshot.sent_title_company.append((str(r["title"]), str(r["company"])))
            elif status == "failed" and int(r["retry_count"] or 0) >= MAX_SEND_RETRIES:
                snapshot.exhausted_dedup_keys.add(dkey)

        return snapshot

    def record_user_job(
        self,
        user_id: str,
        job: JobListing,
        filter_result: FilterResult,
        *,
        status: str,
        error_message: str | None = None,
    ) -> None:
        now = _utc_now_iso()
        sent_at = now if status == "sent" else None
        retry_increment = 1 if status == "failed" else 0
        matched_json = json.dumps(filter_result.matched_keywords, ensure_ascii=False)

        with self._connect() as conn:
            conn.execute(
                self._q(
                    """
                    INSERT INTO user_sent_jobs (
                        user_id, dedup_key, direct_url_key, fingerprint, external_id,
                        site, title, company, location, job_url, work_model, job_type,
                        salary, date_posted, search_term, matched_keywords, status,
                        retry_count, error_message, created_at, updated_at, sent_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(user_id, dedup_key) DO UPDATE SET
                        direct_url_key = COALESCE(excluded.direct_url_key, user_sent_jobs.direct_url_key),
                        status = excluded.status,
                        retry_count = user_sent_jobs.retry_count + excluded.retry_count,
                        error_message = excluded.error_message,
                        updated_at = excluded.updated_at,
                        sent_at = COALESCE(excluded.sent_at, user_sent_jobs.sent_at)
                    """
                ),
                (
                    user_id,
                    job.dedup_key,
                    job.direct_url_key,
                    job.fingerprint,
                    job.external_id,
                    job.site,
                    job.title,
                    job.company,
                    job.location,
                    job.best_url,
                    filter_result.work_model.value,
                    job.job_type,
                    job.salary_display,
                    job.date_posted,
                    job.search_term,
                    matched_json,
                    status,
                    retry_increment,
                    error_message,
                    now,
                    now,
                    sent_at,
                ),
            )

    # ------------------------------------------------------------------
    # Estado global, auditoria de execuções e métricas
    # ------------------------------------------------------------------
    def _set_state_in_conn(self, conn: Any, key: str, value: str) -> None:
        conn.execute(
            self._q(
                """
                INSERT INTO bot_state (key, value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value = excluded.value,
                    updated_at = excluded.updated_at
                """
            ),
            (key, value, _utc_now_iso()),
        )

    def get_state(self, key: str, default: str | None = None) -> str | None:
        with self._connect() as conn:
            row = conn.execute(
                self._q("SELECT value FROM bot_state WHERE key = ? LIMIT 1"),
                (key,),
            ).fetchone()
        return str(row["value"]) if row is not None else default

    def set_state(self, key: str, value: str) -> None:
        with self._connect() as conn:
            self._set_state_in_conn(conn, key, value)

    def start_run(self) -> int:
        with self._connect() as conn:
            if self._is_postgres:
                row = conn.execute(
                    self._q("INSERT INTO runs (started_at, status) VALUES (?, 'running') RETURNING id"),
                    (_utc_now_iso(),),
                ).fetchone()
                assert row is not None
                return int(row["id"])
            cursor = conn.execute(
                "INSERT INTO runs (started_at, status) VALUES (?, 'running')",
                (_utc_now_iso(),),
            )
            assert cursor.lastrowid is not None
            return int(cursor.lastrowid)

    def finish_run(
        self,
        run_id: int,
        *,
        total_scraped: int,
        total_approved: int,
        total_new: int,
        total_sent: int,
        total_failed: int,
        status: str = "completed",
        details: str | None = None,
    ) -> None:
        with self._connect() as conn:
            conn.execute(
                self._q(
                    """
                    UPDATE runs
                    SET finished_at = ?,
                        total_scraped = ?,
                        total_approved = ?,
                        total_new = ?,
                        total_sent = ?,
                        total_failed = ?,
                        status = ?,
                        details = ?
                    WHERE id = ?
                    """
                ),
                (
                    _utc_now_iso(),
                    total_scraped,
                    total_approved,
                    total_new,
                    total_sent,
                    total_failed,
                    status,
                    details,
                    run_id,
                ),
            )

    def cleanup_old_records(self, retention_days: int) -> int:
        """Limpa apenas execuções e falhas antigas; preserva vagas já enviadas permanentemente."""
        if retention_days <= 0:
            return 0
        cutoff = (datetime.now(UTC) - timedelta(days=retention_days)).isoformat()
        with self._connect() as conn:
            cursor = conn.execute(
                self._q("DELETE FROM user_sent_jobs WHERE status != 'sent' AND created_at < ?"),
                (cutoff,),
            )
            conn.execute(
                self._q("DELETE FROM runs WHERE started_at < ?"),
                (cutoff,),
            )
            return int(cursor.rowcount or 0)

    def get_global_stats(self) -> dict[str, int]:
        """Retorna métricas globais da plataforma multiusuário."""
        with self._connect() as conn:
            u_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total_users,
                    SUM(CASE WHEN active = 1 THEN 1 ELSE 0 END) AS active_users
                FROM users
                """
            ).fetchone()
            kw_row = conn.execute(
                "SELECT COUNT(*) AS total_kw, COUNT(DISTINCT term_norm) AS unique_kw FROM user_keywords"
            ).fetchone()
            j_row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total_jobs,
                    SUM(CASE WHEN status = 'sent' THEN 1 ELSE 0 END) AS sent_jobs,
                    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_jobs
                FROM user_sent_jobs
                """
            ).fetchone()
            r_row = conn.execute("SELECT COUNT(*) AS total_runs FROM runs").fetchone()
            b_row = conn.execute("SELECT COUNT(*) AS banned_users FROM banned_users").fetchone()

        return {
            "total_users": int(u_row["total_users"] or 0),
            "active_users": int(u_row["active_users"] or 0),
            "banned_users": int(b_row["banned_users"] or 0),
            "total_keywords": int(kw_row["total_kw"] or 0),
            "unique_keywords": int(kw_row["unique_kw"] or 0),
            "total_jobs": int(j_row["total_jobs"] or 0),
            "sent_jobs": int(j_row["sent_jobs"] or 0),
            "failed_jobs": int(j_row["failed_jobs"] or 0),
            "total_runs": int(r_row["total_runs"] or 0),
        }

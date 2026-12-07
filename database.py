"""Асинхронна робота з PostgreSQL (Neon): пул з'єднань, схема та запити."""

import hashlib
import hmac
import json
import os
import secrets
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, AsyncIterator, Optional

import asyncpg

from planner import DEFAULT_PRESETS, DEFAULT_RHYTHM
from splitter import to_money

SESSION_TTL_DAYS = 30
_POOL: Optional[asyncpg.Pool] = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    id            SERIAL PRIMARY KEY,
    username      TEXT   NOT NULL UNIQUE,
    password_hash TEXT   NOT NULL,
    created_at    TEXT   NOT NULL DEFAULT CURRENT_TIMESTAMP::text
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_username_lower
    ON users (LOWER(username));

CREATE TABLE IF NOT EXISTS sessions (
    token      TEXT    PRIMARY KEY,
    user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    expires_at TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS envelopes (
    id              SERIAL  PRIMARY KEY,
    user_id         INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    name            TEXT    NOT NULL,
    rule_type       TEXT    NOT NULL CHECK (rule_type IN ('percent', 'fixed', 'cap_target')),
    rule_value      TEXT    NOT NULL,
    target_amount   TEXT,
    current_amount  TEXT    NOT NULL DEFAULT '0',
    priority        INTEGER NOT NULL DEFAULT 100,
    is_active       INTEGER NOT NULL DEFAULT 1,
    deadline        TEXT
);

CREATE TABLE IF NOT EXISTS transactions (
    id           SERIAL  PRIMARY KEY,
    user_id      INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at   TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP::text,
    kind         TEXT    NOT NULL,
    amount       TEXT    NOT NULL DEFAULT '0',
    envelope_id  INTEGER,
    description  TEXT,
    details      TEXT,
    undo_data    TEXT,
    is_undone    INTEGER NOT NULL DEFAULT 0,
    op_date      TEXT
);

CREATE TABLE IF NOT EXISTS settings (
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    key     TEXT    NOT NULL,
    value   TEXT    NOT NULL,
    PRIMARY KEY (user_id, key)
);

CREATE TABLE IF NOT EXISTS distribution_rules (
    id          SERIAL  PRIMARY KEY,
    user_id     INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    envelope_id INTEGER NOT NULL REFERENCES envelopes(id) ON DELETE CASCADE,
    percent     TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS quick_logs (
    id          SERIAL  PRIMARY KEY,
    user_id     INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    raw_text    TEXT    NOT NULL,
    parsed_note TEXT,
    amount      TEXT    NOT NULL,
    created_at  TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP::text
);
"""

# (name, rule_type, rule_value, target_amount, current_amount, priority, is_active)
DEFAULT_ENVELOPES = [
    ("Борг", "cap_target", "15", "5000", "0", 1, 1),
    ("Комуналка", "cap_target", "20", "3000", "0", 2, 1),
    ("Резерв / ТО", "percent", "10", None, "0", 3, 1),
]

ENVELOPE_UPDATABLE_FIELDS = {"target_amount", "deadline", "current_amount", "rule_value"}


# ---------- Паролі та сесії ----------

def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000)
    return f"{salt}${digest.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        salt, hex_digest = stored_hash.split("$", 1)
    except ValueError:
        return False
    candidate = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000)
    return hmac.compare_digest(candidate.hex(), hex_digest)


def _get_database_url() -> str:
    url = os.getenv("DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError(
            "Не задано змінну оточення DATABASE_URL. Додай рядок підключення PostgreSQL (Neon) у Render."
        )
    # asyncpg очікує postgresql:// або postgres://
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    return url


async def get_pool() -> asyncpg.Pool:
    global _POOL
    if _POOL is None:
        dsn = _get_database_url()
        # statement_cache_size=0 безпечний і для прямого підключення, і для Neon pooled (-pooler)
        _POOL = await asyncpg.create_pool(
            dsn=dsn,
            min_size=1,
            max_size=10,
            statement_cache_size=0,
        )
    return _POOL


async def close_pool() -> None:
    global _POOL
    if _POOL is not None:
        await _POOL.close()
        _POOL = None


@asynccontextmanager
async def get_db() -> AsyncIterator[asyncpg.Connection]:
    """Бере з'єднання з пулу та відкриває транзакцію (commit при успіху, rollback при помилці)."""
    pool = await get_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            yield conn


# ---------- Ініціалізація ----------

async def _ensure_user_defaults(db: asyncpg.Connection, user_id: int, seed_envelopes: bool) -> None:
    if seed_envelopes:
        cnt = await db.fetchval("SELECT COUNT(*) FROM envelopes WHERE user_id = $1", user_id)
        if int(cnt or 0) == 0:
            await db.executemany(
                """
                INSERT INTO envelopes
                    (user_id, name, rule_type, rule_value, target_amount, current_amount, priority, is_active)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                """,
                [(user_id, *item) for item in DEFAULT_ENVELOPES],
            )
    await db.execute(
        "INSERT INTO settings (user_id, key, value) VALUES ($1, 'hand_cash', '0') ON CONFLICT DO NOTHING",
        user_id,
    )
    await db.execute(
        "INSERT INTO settings (user_id, key, value) VALUES ($1, 'income_rhythm', $2) ON CONFLICT DO NOTHING",
        user_id,
        DEFAULT_RHYTHM,
    )
    await db.execute(
        "INSERT INTO settings (user_id, key, value) VALUES ($1, 'income_presets', $2) ON CONFLICT DO NOTHING",
        user_id,
        json.dumps(DEFAULT_PRESETS),
    )


async def init_db() -> None:
    """Створює таблиці у PostgreSQL."""
    async with get_db() as db:
        await db.execute(SCHEMA)


# ---------- Користувачі та сесії ----------

async def create_user(db: asyncpg.Connection, username: str, password: str) -> dict[str, Any]:
    clean_name = username.strip()
    pw_hash = hash_password(password)
    row = await db.fetchrow(
        """
        INSERT INTO users (username, password_hash)
        VALUES ($1, $2)
        RETURNING id, username, created_at
        """,
        clean_name,
        pw_hash,
    )
    user = dict(row)
    await _ensure_user_defaults(db, int(user["id"]), seed_envelopes=True)
    return user


async def authenticate_user(db: asyncpg.Connection, username: str, password: str) -> Optional[dict[str, Any]]:
    row = await db.fetchrow(
        "SELECT id, username, password_hash, created_at FROM users WHERE LOWER(username) = LOWER($1)",
        username.strip(),
    )
    if row is None or not verify_password(password, row["password_hash"]):
        return None
    return {"id": int(row["id"]), "username": row["username"], "created_at": row["created_at"]}


async def create_session(db: asyncpg.Connection, user_id: int) -> str:
    token = secrets.token_urlsafe(32)
    expires_at = (datetime.now(timezone.utc) + timedelta(days=SESSION_TTL_DAYS)).isoformat()
    await db.execute(
        "INSERT INTO sessions (token, user_id, expires_at) VALUES ($1, $2, $3)",
        token,
        user_id,
        expires_at,
    )
    return token


async def get_user_by_token(db: asyncpg.Connection, token: str) -> Optional[dict[str, Any]]:
    if not token:
        return None
    row = await db.fetchrow(
        """
        SELECT u.id, u.username, u.created_at, s.expires_at
        FROM sessions s
        JOIN users u ON u.id = s.user_id
        WHERE s.token = $1
        """,
        token,
    )
    if row is None:
        return None
    expires_at = datetime.fromisoformat(row["expires_at"])
    if expires_at <= datetime.now(timezone.utc):
        await db.execute("DELETE FROM sessions WHERE token = $1", token)
        return None
    return {"id": int(row["id"]), "username": row["username"], "created_at": row["created_at"]}


async def delete_session(db: asyncpg.Connection, token: str) -> None:
    await db.execute("DELETE FROM sessions WHERE token = $1", token)


# ---------- Конверти ----------

async def fetch_envelopes(db: asyncpg.Connection, user_id: int, only_active: bool = False) -> list[dict[str, Any]]:
    if only_active:
        rows = await db.fetch(
            "SELECT * FROM envelopes WHERE user_id = $1 AND is_active = 1 ORDER BY priority, id",
            user_id,
        )
    else:
        rows = await db.fetch(
            "SELECT * FROM envelopes WHERE user_id = $1 ORDER BY priority, id",
            user_id,
        )
    return [dict(r) for r in rows]


async def fetch_envelope(db: asyncpg.Connection, user_id: int, env_id: int) -> Optional[dict[str, Any]]:
    row = await db.fetchrow("SELECT * FROM envelopes WHERE id = $1 AND user_id = $2", env_id, user_id)
    return dict(row) if row else None


async def create_envelope(
    db: asyncpg.Connection,
    user_id: int,
    name: str,
    rule_type: str,
    rule_value: Decimal,
    target_amount: Optional[Decimal],
    current_amount: Decimal,
    priority: int,
    deadline: Optional[date] = None,
) -> int:
    env_id = await db.fetchval(
        """
        INSERT INTO envelopes
            (user_id, name, rule_type, rule_value, target_amount, current_amount, priority, is_active, deadline)
        VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8)
        RETURNING id
        """,
        user_id,
        name,
        rule_type,
        str(to_money(rule_value)),
        str(to_money(target_amount)) if target_amount is not None else None,
        str(to_money(current_amount)),
        priority,
        deadline.isoformat() if deadline else None,
    )
    return int(env_id)


async def restore_envelope(db: asyncpg.Connection, user_id: int, row: dict[str, Any]) -> None:
    """Повертає конверт зі знімка (для скасування видалення) в межах користувача."""
    await db.execute(
        """
        INSERT INTO envelopes
            (id, user_id, name, rule_type, rule_value, target_amount, current_amount,
             priority, is_active, deadline)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        """,
        row["id"],
        user_id,
        row["name"],
        row["rule_type"],
        row["rule_value"],
        row["target_amount"],
        row["current_amount"],
        row["priority"],
        row["is_active"],
        row.get("deadline"),
    )
    await db.execute(
        "SELECT setval(pg_get_serial_sequence('envelopes', 'id'), COALESCE((SELECT MAX(id) FROM envelopes), 1), true)"
    )


async def update_envelope_amount(db: asyncpg.Connection, user_id: int, env_id: int, amount: Decimal) -> None:
    await db.execute(
        "UPDATE envelopes SET current_amount = $1 WHERE id = $2 AND user_id = $3",
        str(to_money(amount)),
        env_id,
        user_id,
    )


async def update_envelope_fields(
    db: asyncpg.Connection,
    user_id: int,
    env_id: int,
    fields: dict[str, Any],
) -> None:
    """Оновлює лише дозволені поля в межах користувача."""
    if not fields:
        return
    unknown = set(fields) - ENVELOPE_UPDATABLE_FIELDS
    if unknown:
        raise ValueError(f"Недозволені поля: {sorted(unknown)}")
    keys = list(fields.keys())
    assignments = ", ".join(f"{key} = ${idx}" for idx, key in enumerate(keys, start=1))
    params: list[Any] = [fields[k] for k in keys]
    params.extend([env_id, user_id])
    await db.execute(
        f"UPDATE envelopes SET {assignments} WHERE id = ${len(keys) + 1} AND user_id = ${len(keys) + 2}",
        *params,
    )


async def delete_envelope(db: asyncpg.Connection, user_id: int, env_id: int) -> None:
    await db.execute("DELETE FROM envelopes WHERE id = $1 AND user_id = $2", env_id, user_id)


async def next_priority(db: asyncpg.Connection, user_id: int) -> int:
    nxt = await db.fetchval(
        "SELECT COALESCE(MAX(priority), 0) + 1 FROM envelopes WHERE user_id = $1",
        user_id,
    )
    return int(nxt or 1)


# ---------- Налаштування ----------

async def get_setting(
    db: asyncpg.Connection,
    user_id: int,
    key: str,
    default: Optional[str] = None,
) -> Optional[str]:
    val = await db.fetchval(
        "SELECT value FROM settings WHERE user_id = $1 AND key = $2",
        user_id,
        key,
    )
    return val if val is not None else default


async def set_setting(db: asyncpg.Connection, user_id: int, key: str, value: str) -> None:
    await db.execute(
        """
        INSERT INTO settings (user_id, key, value)
        VALUES ($1, $2, $3)
        ON CONFLICT (user_id, key) DO UPDATE SET value = EXCLUDED.value
        """,
        user_id,
        key,
        value,
    )


async def get_hand_cash(db: asyncpg.Connection, user_id: int) -> Decimal:
    raw = await get_setting(db, user_id, "hand_cash", "0")
    return to_money(raw)


async def set_hand_cash(db: asyncpg.Connection, user_id: int, value: Decimal) -> None:
    await set_setting(db, user_id, "hand_cash", str(to_money(value)))


# ---------- Транзакції (журнал) ----------

async def add_transaction(
    db: asyncpg.Connection,
    user_id: int,
    kind: str,
    amount: Decimal,
    envelope_id: Optional[int] = None,
    description: Optional[str] = None,
    details: Optional[str] = None,
    op_date: Optional[str] = None,
    undo_data: Optional[dict[str, Any]] = None,
) -> int:
    tx_id = await db.fetchval(
        """
        INSERT INTO transactions
            (user_id, kind, amount, envelope_id, description, details, op_date, undo_data, is_undone)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 0)
        RETURNING id
        """,
        user_id,
        kind,
        str(to_money(amount)),
        envelope_id,
        description,
        details,
        op_date or date.today().isoformat(),
        json.dumps(undo_data, ensure_ascii=False) if undo_data is not None else None,
    )
    return int(tx_id)


async def fetch_recent_transactions(
    db: asyncpg.Connection,
    user_id: int,
    limit: int = 15,
) -> list[dict[str, Any]]:
    rows = await db.fetch(
        """
        SELECT t.id, t.created_at, t.op_date, t.kind, t.amount, t.envelope_id,
               t.description, t.is_undone, e.name AS envelope_name
        FROM transactions t
        LEFT JOIN envelopes e ON e.id = t.envelope_id AND e.user_id = t.user_id
        WHERE t.user_id = $1
        ORDER BY t.id DESC
        LIMIT $2
        """,
        user_id,
        limit,
    )
    return [dict(r) for r in rows]


async def fetch_last_undoable(db: asyncpg.Connection, user_id: int) -> Optional[dict[str, Any]]:
    """Остання операція користувача, яку ще не скасовано (сам 'undo' не скасовується)."""
    row = await db.fetchrow(
        "SELECT * FROM transactions WHERE user_id = $1 AND is_undone = 0 AND kind != 'undo' "
        "ORDER BY id DESC LIMIT 1",
        user_id,
    )
    return dict(row) if row else None


async def mark_undone(db: asyncpg.Connection, user_id: int, tx_id: int) -> None:
    await db.execute(
        "UPDATE transactions SET is_undone = 1 WHERE id = $1 AND user_id = $2",
        tx_id,
        user_id,
    )


async def fetch_income_history(
    db: asyncpg.Connection,
    user_id: int,
    since: str,
) -> list[tuple[str, Optional[str]]]:
    rows = await db.fetch(
        "SELECT op_date, details FROM transactions "
        "WHERE user_id = $1 AND kind = 'income' AND is_undone = 0 AND op_date >= $2",
        user_id,
        since,
    )
    return [(r["op_date"], r["details"]) for r in rows]


async def fetch_last_income_date(db: asyncpg.Connection, user_id: int) -> Optional[str]:
    return await db.fetchval(
        "SELECT op_date FROM transactions WHERE user_id = $1 AND kind = 'income' AND is_undone = 0 "
        "ORDER BY id DESC LIMIT 1",
        user_id,
    )


async def fetch_transactions_since(
    db: asyncpg.Connection,
    user_id: int,
    since: str,
) -> list[dict[str, Any]]:
    rows = await db.fetch(
        """
        SELECT id, op_date, kind, amount, envelope_id, details, is_undone
        FROM transactions
        WHERE user_id = $1 AND op_date >= $2 AND is_undone = 0 AND kind != 'undo'
        ORDER BY op_date, id
        """,
        user_id,
        since,
    )
    return [dict(r) for r in rows]
    # ---------- Правила авторозподілу та швидкий журнал ----------

async def fetch_distribution_rules(db: asyncpg.Connection, user_id: int) -> list[dict[str, Any]]:
    rows = await db.fetch(
        """
        SELECT r.id, r.envelope_id, r.percent, e.name AS envelope_name, e.current_amount
        FROM distribution_rules r
        JOIN envelopes e ON e.id = r.envelope_id AND e.user_id = r.user_id
        WHERE r.user_id = $1
        ORDER BY r.id
        """,
        user_id,
    )
    return [dict(r) for r in rows]


async def save_distribution_rules(
    db: asyncpg.Connection,
    user_id: int,
    rules: list[tuple[int, Decimal]],
) -> None:
    await db.execute("DELETE FROM distribution_rules WHERE user_id = $1", user_id)
    for env_id, pct in rules:
        await db.execute(
            """
            INSERT INTO distribution_rules (user_id, envelope_id, percent)
            VALUES ($1, $2, $3)
            """,
            user_id,
            env_id,
            str(to_money(pct)),
        )


async def add_quick_log(
    db: asyncpg.Connection,
    user_id: int,
    raw_text: str,
    parsed_note: str,
    amount: Decimal,
) -> int:
    row_id = await db.fetchval(
        """
        INSERT INTO quick_logs (user_id, raw_text, parsed_note, amount)
        VALUES ($1, $2, $3, $4)
        RETURNING id
        """,
        user_id,
        raw_text,
        parsed_note,
        str(to_money(amount)),
    )
    return int(row_id)

"""Асинхронна робота з SQLite (finance.db): схема, міграції та запити."""

import hashlib
import hmac
import json
import secrets
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, AsyncIterator, Optional

import aiosqlite

from planner import DEFAULT_PRESETS, DEFAULT_RHYTHM
from splitter import to_money

DB_PATH = Path(__file__).resolve().parent / "finance.db"

# 0 — початкова схема; 2 — дедлайни, журнал скасувань, дати операцій; 3 — акаунти та ізоляція по user_id
SCHEMA_VERSION = 3
SESSION_TTL_DAYS = 30

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    username      TEXT    NOT NULL UNIQUE COLLATE NOCASE,
    password_hash TEXT    NOT NULL,
    created_at    TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS sessions (
    token      TEXT    PRIMARY KEY,
    user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    expires_at TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS envelopes (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id         INTEGER NOT NULL DEFAULT 1 REFERENCES users(id) ON DELETE CASCADE,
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
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id      INTEGER NOT NULL DEFAULT 1 REFERENCES users(id) ON DELETE CASCADE,
    created_at   TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP,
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
    user_id INTEGER NOT NULL DEFAULT 1 REFERENCES users(id) ON DELETE CASCADE,
    key     TEXT    NOT NULL,
    value   TEXT    NOT NULL,
    PRIMARY KEY (user_id, key)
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


@asynccontextmanager
async def get_db() -> AsyncIterator[aiosqlite.Connection]:
    """Відкриває з'єднання, комітить при успіху і робить rollback при помилці."""
    db = await aiosqlite.connect(DB_PATH)
    db.row_factory = aiosqlite.Row
    await db.execute("PRAGMA foreign_keys = ON")
    try:
        yield db
        await db.commit()
    except Exception:
        await db.rollback()
        raise
    finally:
        await db.close()


# ---------- Міграції ----------

async def _table_columns(db: aiosqlite.Connection, table: str) -> set[str]:
    cur = await db.execute(f"PRAGMA table_info({table})")
    return {row["name"] for row in await cur.fetchall()}


async def _ensure_user_defaults(db: aiosqlite.Connection, user_id: int, seed_envelopes: bool) -> None:
    if seed_envelopes:
        cur = await db.execute("SELECT COUNT(*) AS cnt FROM envelopes WHERE user_id = ?", (user_id,))
        if (await cur.fetchone())["cnt"] == 0:
            await db.executemany(
                """
                INSERT INTO envelopes
                    (user_id, name, rule_type, rule_value, target_amount, current_amount, priority, is_active)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [(user_id, *item) for item in DEFAULT_ENVELOPES],
            )
    await db.execute(
        "INSERT OR IGNORE INTO settings (user_id, key, value) VALUES (?, 'hand_cash', '0')",
        (user_id,),
    )
    await db.execute(
        "INSERT OR IGNORE INTO settings (user_id, key, value) VALUES (?, 'income_rhythm', ?)",
        (user_id, DEFAULT_RHYTHM),
    )
    await db.execute(
        "INSERT OR IGNORE INTO settings (user_id, key, value) VALUES (?, 'income_presets', ?)",
        (user_id, json.dumps(DEFAULT_PRESETS)),
    )


async def _migrate_v2_to_v3(db: aiosqlite.Connection) -> None:
    await db.executescript(
        """
        CREATE TABLE IF NOT EXISTS users (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            username      TEXT    NOT NULL UNIQUE COLLATE NOCASE,
            password_hash TEXT    NOT NULL,
            created_at    TEXT    NOT NULL DEFAULT CURRENT_TIMESTAMP
        );

        CREATE TABLE IF NOT EXISTS sessions (
            token      TEXT    PRIMARY KEY,
            user_id    INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            expires_at TEXT    NOT NULL
        );
        """
    )

    # Створюємо початкового власника для існуючих даних, якщо ще немає жодного користувача
    cur = await db.execute("SELECT id FROM users ORDER BY id LIMIT 1")
    first_user = await cur.fetchone()
    if first_user is None:
        default_pass = hash_password(secrets.token_urlsafe(12))
        await db.execute(
            "INSERT INTO users (username, password_hash) VALUES (?, ?)",
            ("owner", default_pass),
        )
        cur = await db.execute("SELECT id FROM users ORDER BY id LIMIT 1")
        owner_id = int((await cur.fetchone())["id"])
    else:
        owner_id = int(first_user["id"])

    if "user_id" not in await _table_columns(db, "envelopes"):
        await db.execute(f"ALTER TABLE envelopes ADD COLUMN user_id INTEGER NOT NULL DEFAULT {owner_id}")
    await db.execute("UPDATE envelopes SET user_id = ? WHERE user_id IS NULL", (owner_id,))

    if "user_id" not in await _table_columns(db, "transactions"):
        await db.execute(f"ALTER TABLE transactions ADD COLUMN user_id INTEGER NOT NULL DEFAULT {owner_id}")
    await db.execute("UPDATE transactions SET user_id = ? WHERE user_id IS NULL", (owner_id,))

    # Перебудовуємо settings під складний ключ (user_id, key)
    await db.executescript(
        f"""
        CREATE TABLE IF NOT EXISTS settings_v3 (
            user_id INTEGER NOT NULL DEFAULT {owner_id} REFERENCES users(id) ON DELETE CASCADE,
            key     TEXT    NOT NULL,
            value   TEXT    NOT NULL,
            PRIMARY KEY (user_id, key)
        );
        """
    )
    settings_cols = await _table_columns(db, "settings")
    if "user_id" in settings_cols:
        await db.execute(
            "INSERT OR IGNORE INTO settings_v3 (user_id, key, value) SELECT user_id, key, value FROM settings"
        )
    else:
        await db.execute(
            "INSERT OR IGNORE INTO settings_v3 (user_id, key, value) SELECT ?, key, value FROM settings",
            (owner_id,),
        )
    await db.execute("DROP TABLE settings")
    await db.execute("ALTER TABLE settings_v3 RENAME TO settings")

    await _ensure_user_defaults(db, owner_id, seed_envelopes=False)


async def _migrate(db: aiosqlite.Connection) -> None:
    cur = await db.execute("PRAGMA user_version")
    version = (await cur.fetchone())[0]
    if version >= SCHEMA_VERSION:
        return

    if version < 2:
        if "deadline" not in await _table_columns(db, "envelopes"):
            await db.execute("ALTER TABLE envelopes ADD COLUMN deadline TEXT")

        tx_cols = await _table_columns(db, "transactions")
        if "undo_data" not in tx_cols:
            await db.execute("ALTER TABLE transactions ADD COLUMN undo_data TEXT")
        if "is_undone" not in tx_cols:
            await db.execute("ALTER TABLE transactions ADD COLUMN is_undone INTEGER NOT NULL DEFAULT 0")
        if "op_date" not in tx_cols:
            await db.execute("ALTER TABLE transactions ADD COLUMN op_date TEXT")
            await db.execute("UPDATE transactions SET op_date = date(created_at) WHERE op_date IS NULL")

    if version < 3:
        await _migrate_v2_to_v3(db)

    await db.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")


async def init_db() -> None:
    """Створює таблиці та виконує міграції."""
    async with get_db() as db:
        await db.executescript(SCHEMA)
        await _migrate(db)


# ---------- Користувачі та сесії ----------

async def create_user(db: aiosqlite.Connection, username: str, password: str) -> dict[str, Any]:
    clean_name = username.strip()
    pw_hash = hash_password(password)
    await db.execute(
        "INSERT INTO users (username, password_hash) VALUES (?, ?)",
        (clean_name, pw_hash),
    )
    cur = await db.execute("SELECT id, username, created_at FROM users WHERE username = ?", (clean_name,))
    row = dict(await cur.fetchone())
    await _ensure_user_defaults(db, int(row["id"]), seed_envelopes=True)
    return row


async def authenticate_user(db: aiosqlite.Connection, username: str, password: str) -> Optional[dict[str, Any]]:
    cur = await db.execute(
        "SELECT id, username, password_hash, created_at FROM users WHERE username = ?",
        (username.strip(),),
    )
    row = await cur.fetchone()
    if row is None or not verify_password(password, row["password_hash"]):
        return None
    return {"id": int(row["id"]), "username": row["username"], "created_at": row["created_at"]}


async def create_session(db: aiosqlite.Connection, user_id: int) -> str:
    token = secrets.token_urlsafe(32)
    expires_at = (datetime.now(timezone.utc) + timedelta(days=SESSION_TTL_DAYS)).isoformat()
    await db.execute(
        "INSERT INTO sessions (token, user_id, expires_at) VALUES (?, ?, ?)",
        (token, user_id, expires_at),
    )
    return token


async def get_user_by_token(db: aiosqlite.Connection, token: str) -> Optional[dict[str, Any]]:
    if not token:
        return None
    cur = await db.execute(
        """
        SELECT u.id, u.username, u.created_at, s.expires_at
        FROM sessions s
        JOIN users u ON u.id = s.user_id
        WHERE s.token = ?
        """,
        (token,),
    )
    row = await cur.fetchone()
    if row is None:
        return None
    expires_at = datetime.fromisoformat(row["expires_at"])
    if expires_at <= datetime.now(timezone.utc):
        await db.execute("DELETE FROM sessions WHERE token = ?", (token,))
        return None
    return {"id": int(row["id"]), "username": row["username"], "created_at": row["created_at"]}


async def delete_session(db: aiosqlite.Connection, token: str) -> None:
    await db.execute("DELETE FROM sessions WHERE token = ?", (token,))


# ---------- Конверти ----------

async def fetch_envelopes(db: aiosqlite.Connection, user_id: int, only_active: bool = False) -> list[dict[str, Any]]:
    sql = "SELECT * FROM envelopes WHERE user_id = ?"
    params: list[Any] = [user_id]
    if only_active:
        sql += " AND is_active = 1"
    sql += " ORDER BY priority, id"
    cur = await db.execute(sql, params)
    return [dict(r) for r in await cur.fetchall()]


async def fetch_envelope(db: aiosqlite.Connection, user_id: int, env_id: int) -> Optional[dict[str, Any]]:
    cur = await db.execute("SELECT * FROM envelopes WHERE id = ? AND user_id = ?", (env_id, user_id))
    row = await cur.fetchone()
    return dict(row) if row else None


async def create_envelope(
    db: aiosqlite.Connection,
    user_id: int,
    name: str,
    rule_type: str,
    rule_value: Decimal,
    target_amount: Optional[Decimal],
    current_amount: Decimal,
    priority: int,
    deadline: Optional[date] = None,
) -> int:
    cur = await db.execute(
        """
        INSERT INTO envelopes
            (user_id, name, rule_type, rule_value, target_amount, current_amount, priority, is_active, deadline)
        VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
        """,
        (
            user_id,
            name,
            rule_type,
            str(to_money(rule_value)),
            str(to_money(target_amount)) if target_amount is not None else None,
            str(to_money(current_amount)),
            priority,
            deadline.isoformat() if deadline else None,
        ),
    )
    return int(cur.lastrowid)


async def restore_envelope(db: aiosqlite.Connection, user_id: int, row: dict[str, Any]) -> None:
    """Повертає конверт зі знімка (для скасування видалення) в межах користувача."""
    await db.execute(
        """
        INSERT INTO envelopes
            (id, user_id, name, rule_type, rule_value, target_amount, current_amount,
             priority, is_active, deadline)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            row["id"], user_id, row["name"], row["rule_type"], row["rule_value"],
            row["target_amount"], row["current_amount"], row["priority"],
            row["is_active"], row.get("deadline"),
        ),
    )


async def update_envelope_amount(db: aiosqlite.Connection, user_id: int, env_id: int, amount: Decimal) -> None:
    await db.execute(
        "UPDATE envelopes SET current_amount = ? WHERE id = ? AND user_id = ?",
        (str(to_money(amount)), env_id, user_id),
    )


async def update_envelope_fields(
    db: aiosqlite.Connection,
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
    assignments = ", ".join(f"{key} = ?" for key in fields)
    await db.execute(
        f"UPDATE envelopes SET {assignments} WHERE id = ? AND user_id = ?",
        (*fields.values(), env_id, user_id),
    )


async def delete_envelope(db: aiosqlite.Connection, user_id: int, env_id: int) -> None:
    await db.execute("DELETE FROM envelopes WHERE id = ? AND user_id = ?", (env_id, user_id))


async def next_priority(db: aiosqlite.Connection, user_id: int) -> int:
    cur = await db.execute(
        "SELECT COALESCE(MAX(priority), 0) + 1 AS nxt FROM envelopes WHERE user_id = ?",
        (user_id,),
    )
    row = await cur.fetchone()
    return int(row["nxt"])


# ---------- Налаштування ----------

async def get_setting(
    db: aiosqlite.Connection,
    user_id: int,
    key: str,
    default: Optional[str] = None,
) -> Optional[str]:
    cur = await db.execute(
        "SELECT value FROM settings WHERE user_id = ? AND key = ?",
        (user_id, key),
    )
    row = await cur.fetchone()
    return row["value"] if row else default


async def set_setting(db: aiosqlite.Connection, user_id: int, key: str, value: str) -> None:
    await db.execute(
        "INSERT INTO settings (user_id, key, value) VALUES (?, ?, ?) "
        "ON CONFLICT(user_id, key) DO UPDATE SET value = excluded.value",
        (user_id, key, value),
    )


async def get_hand_cash(db: aiosqlite.Connection, user_id: int) -> Decimal:
    raw = await get_setting(db, user_id, "hand_cash", "0")
    return to_money(raw)


async def set_hand_cash(db: aiosqlite.Connection, user_id: int, value: Decimal) -> None:
    await set_setting(db, user_id, "hand_cash", str(to_money(value)))


# ---------- Транзакції (журнал) ----------

async def add_transaction(
    db: aiosqlite.Connection,
    user_id: int,
    kind: str,
    amount: Decimal,
    envelope_id: Optional[int] = None,
    description: Optional[str] = None,
    details: Optional[str] = None,
    op_date: Optional[str] = None,
    undo_data: Optional[dict[str, Any]] = None,
) -> int:
    cur = await db.execute(
        """
        INSERT INTO transactions
            (user_id, kind, amount, envelope_id, description, details, op_date, undo_data, is_undone)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0)
        """,
        (
            user_id,
            kind,
            str(to_money(amount)),
            envelope_id,
            description,
            details,
            op_date or date.today().isoformat(),
            json.dumps(undo_data, ensure_ascii=False) if undo_data is not None else None,
        ),
    )
    return int(cur.lastrowid)


async def fetch_recent_transactions(
    db: aiosqlite.Connection,
    user_id: int,
    limit: int = 15,
) -> list[dict[str, Any]]:
    cur = await db.execute(
        """
        SELECT t.id, t.created_at, t.op_date, t.kind, t.amount, t.envelope_id,
               t.description, t.is_undone, e.name AS envelope_name
        FROM transactions t
        LEFT JOIN envelopes e ON e.id = t.envelope_id AND e.user_id = t.user_id
        WHERE t.user_id = ?
        ORDER BY t.id DESC
        LIMIT ?
        """,
        (user_id, limit),
    )
    return [dict(r) for r in await cur.fetchall()]


async def fetch_last_undoable(db: aiosqlite.Connection, user_id: int) -> Optional[dict[str, Any]]:
    """Остання операція користувача, яку ще не скасовано (сам 'undo' не скасовується)."""
    cur = await db.execute(
        "SELECT * FROM transactions WHERE user_id = ? AND is_undone = 0 AND kind != 'undo' "
        "ORDER BY id DESC LIMIT 1",
        (user_id,),
    )
    row = await cur.fetchone()
    return dict(row) if row else None


async def mark_undone(db: aiosqlite.Connection, user_id: int, tx_id: int) -> None:
    await db.execute(
        "UPDATE transactions SET is_undone = 1 WHERE id = ? AND user_id = ?",
        (tx_id, user_id),
    )


async def fetch_income_history(
    db: aiosqlite.Connection,
    user_id: int,
    since: str,
) -> list[tuple[str, Optional[str]]]:
    cur = await db.execute(
        "SELECT op_date, details FROM transactions "
        "WHERE user_id = ? AND kind = 'income' AND is_undone = 0 AND op_date >= ?",
        (user_id, since),
    )
    return [(r["op_date"], r["details"]) for r in await cur.fetchall()]


async def fetch_last_income_date(db: aiosqlite.Connection, user_id: int) -> Optional[str]:
    cur = await db.execute(
        "SELECT op_date FROM transactions WHERE user_id = ? AND kind = 'income' AND is_undone = 0 "
        "ORDER BY id DESC LIMIT 1",
        (user_id,),
    )
    row = await cur.fetchone()
    return row["op_date"] if row else None


async def fetch_transactions_since(
    db: aiosqlite.Connection,
    user_id: int,
    since: str,
) -> list[dict[str, Any]]:
    cur = await db.execute(
        """
        SELECT id, op_date, kind, amount, envelope_id, details, is_undone
        FROM transactions
        WHERE user_id = ? AND op_date >= ? AND is_undone = 0 AND kind != 'undo'
        ORDER BY op_date, id
        """,
        (user_id, since),
    )
    return [dict(r) for r in await cur.fetchall()]
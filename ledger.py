"""
Журнал операцій: скасування останньої дії з коректним відкатом балансів.

Принцип: скасовується тільки ОСТАННЯ нескасована операція (стек, LIFO) поточного користувача.
Завдяки цьому стан бази після операції дорівнює стану до операції плюс її ефект,
тож відкат можна виконати з даних самої операції.

Виконується в одній транзакції: при помилці весь відкат відміняється (rollback у get_db).
"""
from decimal import Decimal
import re
import json
from datetime import date
from typing import Any, Awaitable, Callable

import asyncpg

from database import (
    add_quick_log,
    add_transaction,
    delete_envelope,
    fetch_distribution_rules,
    fetch_envelope,
    fetch_last_undoable,
    get_hand_cash,
    mark_undone,
    restore_envelope,
    set_hand_cash,
    update_envelope_amount,
    update_envelope_fields,
)

from splitter import to_money


class LedgerError(Exception):
    """Операцію не можна скасувати. Текст можна показати користувачу."""


async def _undo_income(db: asyncpg.Connection, user_id: int, tx: dict[str, Any], _: Any) -> None:
    details = json.loads(tx["details"] or "{}")
    for alloc in details.get("allocations", []):
        amount = to_money(alloc["amount"])
        if amount <= 0 or alloc.get("envelope_id") is None:
            continue
        env = await fetch_envelope(db, user_id, alloc["envelope_id"])
        if env is None:
            raise LedgerError("Не можна скасувати: конверт із цієї виручки не знайдено")
        await update_envelope_amount(db, user_id, env["id"], to_money(env["current_amount"]) - amount)

    hand_cash = await get_hand_cash(db, user_id)
    await set_hand_cash(db, user_id, hand_cash - to_money(details.get("hand_cash", "0")))


async def _undo_payout(db: asyncpg.Connection, user_id: int, tx: dict[str, Any], _: Any) -> None:
    env = await fetch_envelope(db, user_id, tx["envelope_id"])
    if env is None:
        raise LedgerError("Не можна скасувати: конверт для цієї виплати не знайдено")
    await update_envelope_amount(
        db, user_id, env["id"], to_money(env["current_amount"]) + to_money(tx["amount"])
    )


async def _undo_envelope_created(db: asyncpg.Connection, user_id: int, tx: dict[str, Any], _: Any) -> None:
    if tx["envelope_id"] is None:
        raise LedgerError("Не можна скасувати: невідомий конверт")
    await delete_envelope(db, user_id, tx["envelope_id"])


async def _undo_envelope_deleted(
    db: asyncpg.Connection,
    user_id: int,
    tx: dict[str, Any],
    data: Any,
) -> None:
    if not data or "envelope" not in data:
        raise LedgerError("Цю операцію створено до оновлення, відкат неможливий")
    await restore_envelope(db, user_id, data["envelope"])
    leftover = to_money(tx["amount"])
    if leftover > 0:
        hand_cash = await get_hand_cash(db, user_id)
        await set_hand_cash(db, user_id, hand_cash - leftover)


async def _undo_envelope_updated(
    db: asyncpg.Connection,
    user_id: int,
    tx: dict[str, Any],
    data: Any,
) -> None:
    if not data or "before" not in data:
        raise LedgerError("Цю операцію створено до оновлення, відкат неможливий")
    await update_envelope_fields(db, user_id, tx["envelope_id"], data["before"])


async def _shift_envelope(db: asyncpg.Connection, user_id: int, env_id: Any, delta: Decimal, what: str) -> None:
    if env_id is None:
        raise LedgerError(f"Не можна скасувати: невідомий конверт ({what})")
    env = await fetch_envelope(db, user_id, int(env_id))
    if env is None:
        raise LedgerError(f"Не можна скасувати: конверт ({what}) не знайдено")
    await update_envelope_amount(db, user_id, env["id"], to_money(to_money(env["current_amount"]) + delta))


async def _undo_income_split(db: asyncpg.Connection, user_id: int, tx: dict[str, Any], _: Any) -> None:
    details = json.loads(tx["details"] or "{}")
    for alloc in details.get("allocations", []):
        amount = to_money(alloc["amount"])
        if amount > 0:
            await _shift_envelope(db, user_id, alloc.get("envelope_id"), -amount, "з авторозподілу")


async def _undo_transfer(db: asyncpg.Connection, user_id: int, tx: dict[str, Any], _: Any) -> None:
    details = json.loads(tx["details"] or "{}")
    amount = to_money(details.get("amount", tx["amount"]))
    await _shift_envelope(db, user_id, details.get("to_id"), -amount, "отримувач переказу")
    await _shift_envelope(db, user_id, details.get("from_id", tx["envelope_id"]), amount, "джерело переказу")


async def _undo_quick_expense(db: asyncpg.Connection, user_id: int, tx: dict[str, Any], _: Any) -> None:
    details = json.loads(tx["details"] or "{}")
    amount = to_money(tx["amount"])
    if details.get("source") == "hand_cash":
        await set_hand_cash(db, user_id, to_money(await get_hand_cash(db, user_id) + amount))
    else:
        await _shift_envelope(db, user_id, tx["envelope_id"], amount, "швидкої витрати")
    log_id = details.get("quick_log_id")
    if log_id is not None:
        await db.execute("DELETE FROM quick_logs WHERE id = $1 AND user_id = $2", int(log_id), user_id)


UNDO_LABELS = {
    "income": "Виручка",
    "payout": "Виплата",
    "envelope_created": "Створення конверта",
    "envelope_deleted": "Видалення конверта",
    "envelope_updated": "Зміна цілі/дедлайну",
    "income_split": "Авторозподіл",
    "transfer": "Переказ",
    "quick_expense": "Швидка витрата",
}

_HANDLERS: dict[str, Callable[[asyncpg.Connection, int, dict, Any], Awaitable[None]]] = {
    "income": _undo_income,
    "payout": _undo_payout,
    "envelope_created": _undo_envelope_created,
    "envelope_deleted": _undo_envelope_deleted,
    "envelope_updated": _undo_envelope_updated,
    "income_split": _undo_income_split,
    "transfer": _undo_transfer,
    "quick_expense": _undo_quick_expense,
}


async def undo_last(db: asyncpg.Connection, user_id: int, today: date) -> dict[str, Any]:
    tx = await fetch_last_undoable(db, user_id)
    if tx is None:
        raise LedgerError("Немає операцій, які можна скасувати")

    handler = _HANDLERS.get(tx["kind"])
    if handler is None:
        raise LedgerError("Цей тип операції не можна скасувати")

    undo_data = json.loads(tx["undo_data"]) if tx["undo_data"] else None
    await handler(db, user_id, tx, undo_data)
    await mark_undone(db, user_id, tx["id"])

    label = UNDO_LABELS.get(tx["kind"], tx["kind"])
    await add_transaction(
        db,
        user_id=user_id,
        kind="undo",
        amount=to_money(tx["amount"]),
        envelope_id=tx["envelope_id"],
        description=f"Скасовано: {label}",
        details=json.dumps({"undone_id": tx["id"], "kind": tx["kind"]}, ensure_ascii=False),
        op_date=today.isoformat(),
    )
    return {"undone_id": tx["id"], "kind": tx["kind"]}


async def apply_distribution_rules(
    db: asyncpg.Connection,
    user_id: int,
    total_amount: Decimal,
    note: str = "Авторозподіл доходу",
    today: date | None = None,
) -> dict[str, Any]:
    amount = to_money(total_amount)
    if amount <= Decimal("0"):
        raise LedgerError("Сума має бути більшою за 0")

    rules = await fetch_distribution_rules(db, user_id)
    if not rules:
        raise LedgerError("Немає збережених правил розподілу")

    total_pct = sum(to_money(r["percent"]) for r in rules)
    if total_pct != Decimal("100"):
        raise LedgerError(f"Сума відсотків у правилах має бути 100%, зараз: {total_pct}%")

    allocations = []
    allocated_sum = Decimal("0.00")

    for idx, rule in enumerate(rules):
        pct = to_money(rule["percent"])
        if idx < len(rules) - 1:
            part = to_money(amount * pct / Decimal("100"))
            allocated_sum += part
        else:
            part = to_money(amount - allocated_sum)

        env = await fetch_envelope(db, user_id, int(rule["envelope_id"]))
        if env is None:
            raise LedgerError("Конверт із правила не знайдено")

        new_bal = to_money(env["current_amount"]) + part
        await update_envelope_amount(db, user_id, env["id"], new_bal)
        allocations.append({
            "envelope_id": env["id"],
            "name": env["name"],
            "amount": str(part),
            "new_balance": str(new_bal),
        })

    op_day = (today or date.today()).isoformat()
    await add_transaction(
        db,
        user_id=user_id,
        kind="income_split",
        amount=amount,
        description=note,
        details=json.dumps({"allocations": allocations}, ensure_ascii=False),
        op_date=op_day,
    )
    return {"total": str(amount), "allocations": allocations}


async def transfer_envelope_funds(
    db: asyncpg.Connection,
    user_id: int,
    from_envelope_id: int,
    to_envelope_id: int,
    amount: Decimal,
    note: str = "Переказ між конвертами",
    today: date | None = None,
) -> dict[str, Any]:
    if from_envelope_id == to_envelope_id:
        raise LedgerError("Обери два різні конверти")

    transfer_amt = to_money(amount)
    if transfer_amt <= Decimal("0"):
        raise LedgerError("Сума переказу має бути більшою за 0")

    src = await fetch_envelope(db, user_id, from_envelope_id)
    dst = await fetch_envelope(db, user_id, to_envelope_id)
    if src is None or dst is None:
        raise LedgerError("Один із конвертів не знайдено")

    src_bal = to_money(src["current_amount"])
    if src_bal < transfer_amt:
        raise LedgerError("Недостатньо коштів у вихідному конверті")

    new_src = to_money(src_bal - transfer_amt)
    new_dst = to_money(to_money(dst["current_amount"]) + transfer_amt)

    await update_envelope_amount(db, user_id, src["id"], new_src)
    await update_envelope_amount(db, user_id, dst["id"], new_dst)

    await add_transaction(
        db,
        user_id=user_id,
        kind="transfer",
        amount=transfer_amt,
        envelope_id=src["id"],
        description=f"{note}: {src['name']} → {dst['name']}",
        details=json.dumps(
            {"from_id": src["id"], "to_id": dst["id"], "amount": str(transfer_amt)},
            ensure_ascii=False,
        ),
        op_date=(today or date.today()).isoformat(),
    )
    return {
        "amount": str(transfer_amt),
        "from_envelope": {"id": src["id"], "name": src["name"], "new_balance": str(new_src)},
        "to_envelope": {"id": dst["id"], "name": dst["name"], "new_balance": str(new_dst)},
    }


def parse_quick_expense_text(raw_text: str) -> tuple[Decimal, str]:
    cleaned = " ".join((raw_text or "").strip().split())
    if not cleaned:
        raise LedgerError("Введи суму та опис витрати")

    match = re.search(r"(?<!\w)(\d+(?:[.,]\d{1,2})?)\s*(?:грн|uah|₴)?(?!\w)", cleaned, flags=re.IGNORECASE)
    if not match:
        raise LedgerError("Не знайшов суму в тексті")

    amount = to_money(match.group(1).replace(",", "."))
    if amount <= Decimal("0"):
        raise LedgerError("Сума має бути більшою за 0")

    rest = (cleaned[: match.start()] + " " + cleaned[match.end() :]).strip()
    note = re.sub(
        r"\b(витрата|оплата|списання|покупка|картка|карта|баланс|залишок|грн|uah)\b",
        "",
        rest,
        flags=re.IGNORECASE,
    )
    note = " ".join(note.split()).strip(" :-–—.,") or "Швидка витрата"
    return amount, note


async def quick_expense_entry(
    db: asyncpg.Connection,
    user_id: int,
    raw_text: str,
    envelope_id: int | None = None,
    source: str = "envelope",
    today: date | None = None,
) -> dict[str, Any]:
    amount, note = parse_quick_expense_text(raw_text)

    if source == "hand_cash":
        current_hand = await get_hand_cash(db, user_id)
        if current_hand < amount:
            raise LedgerError(f"Недостатньо готівки «На руках» (доступно {current_hand} грн)")
        new_hand = to_money(current_hand - amount)
        await set_hand_cash(db, user_id, new_hand)
        log_id = await add_quick_log(db, user_id, raw_text, note, amount)
        await add_transaction(
            db,
            user_id=user_id,
            kind="quick_expense",
            amount=amount,
            envelope_id=None,
            description=f"{note} (на руки)",
            details=json.dumps({"raw_text": raw_text, "source": "hand_cash", "quick_log_id": log_id}, ensure_ascii=False),
            op_date=(today or date.today()).isoformat(),
        )
        return {
            "source": "hand_cash",
            "envelope_id": None,
            "envelope_name": "На руки",
            "amount": str(amount),
            "note": note,
            "new_balance": str(new_hand),
        }

    if envelope_id is not None:
        env = await fetch_envelope(db, user_id, envelope_id)
    else:
        row = await db.fetchrow(
            "SELECT * FROM envelopes WHERE user_id = $1 ORDER BY priority, id LIMIT 1",
            user_id,
        )
        env = dict(row) if row else None

    if env is None:
        raise LedgerError("Не знайдено конверт для списання")

    current_env = to_money(env["current_amount"])
    if current_env < amount:
        raise LedgerError(f"Недостатньо коштів у конверті «{env['name']}» (доступно {current_env} грн)")

    new_bal = to_money(current_env - amount)
    await update_envelope_amount(db, user_id, env["id"], new_bal)
    log_id = await add_quick_log(db, user_id, raw_text, note, amount)
    await add_transaction(
        db,
        user_id=user_id,
        kind="quick_expense",
        amount=amount,
        envelope_id=env["id"],
        description=note,
        details=json.dumps({"raw_text": raw_text, "source": "envelope", "quick_log_id": log_id}, ensure_ascii=False),
        op_date=(today or date.today()).isoformat(),
    )
    return {
        "source": "envelope",
        "envelope_id": env["id"],
        "envelope_name": env["name"],
        "amount": str(amount),
        "note": note,
        "new_balance": str(new_bal),
    }

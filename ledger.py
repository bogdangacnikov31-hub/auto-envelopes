"""
Журнал операцій: скасування останньої дії з коректним відкатом балансів.

Принцип: скасовується тільки ОСТАННЯ нескасована операція (стек, LIFO) поточного користувача.
Завдяки цьому стан бази після операції дорівнює стану до операції плюс її ефект,
тож відкат можна виконати з даних самої операції.

Виконується в одній транзакції: при помилці весь відкат відміняється (rollback у get_db).
"""

import json
from datetime import date
from typing import Any, Awaitable, Callable

import aiosqlite

from database import (
    add_transaction,
    delete_envelope,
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


async def _undo_income(db: aiosqlite.Connection, user_id: int, tx: dict[str, Any], _: Any) -> None:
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


async def _undo_payout(db: aiosqlite.Connection, user_id: int, tx: dict[str, Any], _: Any) -> None:
    env = await fetch_envelope(db, user_id, tx["envelope_id"])
    if env is None:
        raise LedgerError("Не можна скасувати: конверт для цієї виплати не знайдено")
    await update_envelope_amount(
        db, user_id, env["id"], to_money(env["current_amount"]) + to_money(tx["amount"])
    )


async def _undo_envelope_created(db: aiosqlite.Connection, user_id: int, tx: dict[str, Any], _: Any) -> None:
    if tx["envelope_id"] is None:
        raise LedgerError("Не можна скасувати: невідомий конверт")
    await delete_envelope(db, user_id, tx["envelope_id"])


async def _undo_envelope_deleted(
    db: aiosqlite.Connection,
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
    db: aiosqlite.Connection,
    user_id: int,
    tx: dict[str, Any],
    data: Any,
) -> None:
    if not data or "before" not in data:
        raise LedgerError("Цю операцію створено до оновлення, відкат неможливий")
    await update_envelope_fields(db, user_id, tx["envelope_id"], data["before"])


UNDO_LABELS = {
    "income": "Виручка",
    "payout": "Виплата",
    "envelope_created": "Створення конверта",
    "envelope_deleted": "Видалення конверта",
    "envelope_updated": "Зміна цілі/дедлайну",
}

_HANDLERS: dict[str, Callable[[aiosqlite.Connection, int, dict, Any], Awaitable[None]]] = {
    "income": _undo_income,
    "payout": _undo_payout,
    "envelope_created": _undo_envelope_created,
    "envelope_deleted": _undo_envelope_deleted,
    "envelope_updated": _undo_envelope_updated,
}


async def undo_last(db: aiosqlite.Connection, user_id: int, today: date) -> dict[str, Any]:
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
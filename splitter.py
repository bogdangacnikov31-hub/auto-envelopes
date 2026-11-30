"""Чиста функція розподілу виручки по конвертах. Усі гроші — лише Decimal."""

from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

CENT = Decimal("0.01")
HUNDRED = Decimal("100")
ZERO = Decimal("0.00")


def to_decimal(value: Any) -> Decimal:
    """Безпечно перетворює значення на Decimal. None та порожній рядок -> 0."""
    if value is None or (isinstance(value, str) and value.strip() == ""):
        return Decimal("0")
    try:
        return Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Некоректне число: {value!r}") from exc


def to_money(value: Any) -> Decimal:
    """Перетворює значення на суму з двома знаками після коми."""
    return to_decimal(value).quantize(CENT, rounding=ROUND_HALF_UP)


def calculate_split(income: Any, envelopes: list[dict]) -> dict:
    """
    Розподіляє виручку по активних конвертах за пріоритетом.

    Правила:
      - percent:    відсоток від виручки;
      - fixed:      фіксована сума з кожної виручки;
      - cap_target: відсоток від виручки, але не більше (target_amount - current_amount);
                    якщо ліміт набрано — 0.

    Загальні відрахування ніколи не перевищують виручку. Залишок іде в «На руки».

    Повертає словник:
        {
            "income": Decimal,
            "allocations": [{"envelope_id", "name", "rule_type", "amount": Decimal}, ...],
            "total_allocated": Decimal,
            "hand_cash": Decimal,
        }
    """
    total_income = to_money(income)
    if total_income <= ZERO:
        raise ValueError("Виручка має бути більшою за нуль")

    active = sorted(
        (env for env in envelopes if bool(env.get("is_active", True))),
        key=lambda env: (int(env.get("priority") or 0), int(env.get("id") or 0)),
    )

    remaining = total_income
    allocations: list[dict] = []

    for env in active:
        rule_type = env.get("rule_type")
        rule_value = to_decimal(env.get("rule_value"))

        if rule_type == "percent":
            raw = total_income * rule_value / HUNDRED

        elif rule_type == "fixed":
            raw = rule_value

        elif rule_type == "cap_target":
            want = total_income * rule_value / HUNDRED
            target = env.get("target_amount")
            if target is None:
                raw = want
            else:
                room = to_decimal(target) - to_decimal(env.get("current_amount"))
                raw = min(want, room) if room > 0 else Decimal("0")

        else:
            raw = Decimal("0")

        amount = to_money(max(raw, Decimal("0")))
        amount = min(amount, remaining)  # не перевищувати залишок виручки
        remaining -= amount

        allocations.append(
            {
                "envelope_id": env.get("id"),
                "name": env.get("name", ""),
                "rule_type": rule_type,
                "amount": amount,
            }
        )

    return {
        "income": total_income,
        "allocations": allocations,
        "total_allocated": total_income - remaining,
        "hand_cash": remaining,
    }
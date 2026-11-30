"""
Чиста логіка планування: ритми доходу, дедлайни, темп накопичень, підказки.

Без БД, FastAPI та браузера: усі дати передаються ззовні (today),
тому функції детерміновані. Цей модуль можна перенести в офлайн-додаток як є.
"""

from __future__ import annotations

import math
from datetime import date, timedelta
from decimal import Decimal
from typing import Any, Optional

from splitter import ZERO, to_money

BASE_WINDOW_DAYS = 30
DEFAULT_RHYTHM = "daily"
DEFAULT_PRESETS = [500, 1000, 1500, 2000]

# period_days = None означає "нерегулярно": прогноз рахується за днями
RHYTHMS: dict[str, dict[str, Any]] = {
    "daily": {"label": "Щодня / за зміну", "period_days": 1, "unit": "зміну"},
    "weekly": {"label": "Щотижня", "period_days": 7, "unit": "тиждень"},
    "biweekly": {"label": "Раз на два тижні", "period_days": 14, "unit": "2 тижні"},
    "monthly": {"label": "Щомісяця", "period_days": 30, "unit": "місяць"},
    "irregular": {"label": "Нерегулярно / вручну", "period_days": None, "unit": "день"},
}


def is_valid_rhythm(key: Any) -> bool:
    return key in RHYTHMS


def observation_window(rhythm: str) -> int:
    """Скільки днів назад враховувати для фактичного темпу: не менше 30 або два періоди."""
    period = RHYTHMS[rhythm]["period_days"] or 1
    return max(BASE_WINDOW_DAYS, 2 * period)


def days_left(deadline: date, today: date) -> int:
    """Днів до строку включно із сьогоднішнім (сьогодні = 1). Значення ≤ 0 означає, що строк минув."""
    return (deadline - today).days + 1


def pace_by_envelope(
    history: list[tuple[date, dict[int, Decimal]]],
    today: date,
    window: int,
) -> dict[int, Decimal]:
    """
    history: [(дата операції, {envelope_id: сума внеску}), ...]
    Повертає середній фактичний внесок у конверт за день у межах вікна window.
    """
    start = today - timedelta(days=window - 1)
    totals: dict[int, Decimal] = {}
    for day, allocations in history:
        if not start <= day <= today:
            continue
        for env_id, amount in allocations.items():
            totals[env_id] = totals.get(env_id, ZERO) + amount
    return {env_id: to_money(total / window) for env_id, total in totals.items()}


def analyze_envelope(
    env: dict[str, Any],
    today: date,
    daily_rate: Decimal,
    rhythm: str,
) -> Optional[dict[str, Any]]:
    """
    Аналіз конверта з ціллю та дедлайном.
    Повертає None, якщо ціль або дедлайн не задані.

    Статуси:
      done      — ціль досягнута;
      on_track  — при поточному темпі встигаємо;
      at_risk   — при поточному темпі не встигаємо (є extra_needed);
      overdue   — строк минув, ціль не досягнута.
    """
    if env.get("target_amount") is None or not env.get("deadline"):
        return None

    raw_deadline = env["deadline"]
    deadline = date.fromisoformat(raw_deadline) if isinstance(raw_deadline, str) else raw_deadline
    target = to_money(env["target_amount"])
    current = to_money(env["current_amount"])
    remaining = max(target - current, ZERO)
    days = days_left(deadline, today)

    cfg = RHYTHMS[rhythm]
    period_days = cfg["period_days"]
    expected_per_period = to_money(daily_rate * (period_days or 1))

    result: dict[str, Any] = {
        "target": str(target),
        "current": str(current),
        "remaining": str(remaining),
        "deadline": deadline.isoformat(),
        "days_left": days,
        "unit": cfg["unit"],
        "daily_rate": str(to_money(daily_rate)),
        "expected_per_period": str(expected_per_period),
        "periods_left": None,
        "need_per_day": None,
        "need_per_period": None,
        "projected": None,
        "extra_needed": "0.00",
    }

    if remaining > ZERO and days > 0:
        units = days if period_days is None else max(1, math.ceil(days / period_days))
        projected = to_money(daily_rate * days)
        extra = max(remaining - projected, ZERO)
        result.update(
            periods_left=units,
            need_per_day=str(to_money(remaining / days)),
            need_per_period=str(to_money(remaining / units)),
            projected=str(projected),
            extra_needed=str(to_money(extra)),
        )
        status = "on_track" if projected >= remaining else "at_risk"
    elif remaining == ZERO:
        status = "done"
    else:
        status = "overdue"
        result["extra_needed"] = str(to_money(remaining))

    result["status"] = status
    return result


def rhythm_hint(rhythm: str, last_income: Optional[date], today: date) -> Optional[str]:
    """Підказка, якщо очікуваний період надходжень минув без виручки."""
    if last_income is None:
        return "Надходжень ще не було. Внесіть першу виручку, щоб бачити темп."

    cfg = RHYTHMS[rhythm]
    period = cfg["period_days"]
    if period is None:
        return None

    gap = (today - last_income).days
    if gap >= period:
        return (
            f"Від останньої виручки минуло {gap} дн. "
            f"Очікуваний період «{cfg['label'].lower()}» вже минув."
        )
    return None
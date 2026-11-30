"""
Аналітика за періодами: тиждень (7 днів), місяць (30), рік (365) з порівнянням
з попереднім аналогічним періодом.

Чиста логіка: без БД, FastAPI та браузера. На вхід — список операцій і конвертів,
на вихід — JSON-сумісний словник із рядками для сум. Схему БД не змінює.
У статистику входять лише актуальні операції: is_undone = 0 і kind != 'undo'.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Optional

from splitter import ZERO, to_money

PERIODS: dict[str, dict[str, Any]] = {
    "week": {"label": "Тиждень", "days": 7, "bucket": "day"},
    "month": {"label": "Місяць", "days": 30, "bucket": "day"},
    "year": {"label": "Рік", "days": 365, "bucket": "month"},
}

METRIC_LABELS = {
    "income": "Загальний дохід",
    "allocated": "Сума по конвертах",
    "hand_cash": "На руки",
    "payouts": "Виплати",
}

# Для виплат зростання — це погано, тож UI інвертує колір зміни
INVERTED_METRICS = {"payouts"}

HAND_CASH_LABEL = "На руки"
DELETED_ENVELOPE_LABEL = "Видалений конверт"
PCT_STEP = Decimal("0.1")


def is_valid_period(period: Any) -> bool:
    return period in PERIODS


def period_windows(period: str, today: date) -> dict[str, Any]:
    """Поточний період закінчується сьогодні, попередній іде безпосередньо перед ним."""
    days = PERIODS[period]["days"]
    cur_start = today - timedelta(days=days - 1)
    prev_end = cur_start - timedelta(days=1)
    prev_start = prev_end - timedelta(days=days - 1)
    return {
        "days": days,
        "current": (cur_start, today),
        "previous": (prev_start, prev_end),
    }


def earliest_day(period: str, today: date) -> date:
    """Найраніша дата, потрібна для розрахунку (початок попереднього періоду)."""
    return period_windows(period, today)["previous"][0]


def is_actual(tx: dict[str, Any]) -> bool:
    """Чи враховувати операцію в статистиці: не скасована і не сама скасування."""
    return not tx.get("is_undone") and tx.get("kind") != "undo"


def _parse_day(raw: Any) -> Optional[date]:
    try:
        return date.fromisoformat(str(raw)[:10])
    except (TypeError, ValueError):
        return None


def _parse_details(raw: Any) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except (TypeError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _zero_day() -> dict[str, Decimal]:
    return {"income": ZERO, "allocated": ZERO, "hand_cash": ZERO, "payouts": ZERO}


def _aggregate(transactions: list[dict[str, Any]], start: date, end: date) -> dict[str, Any]:
    """Агрегує актуальні операції в межах [start, end]."""
    totals = _zero_day()
    counts = {"income": 0, "payouts": 0}
    by_day: dict[date, dict[str, Decimal]] = {}
    env_alloc: dict[int, Decimal] = {}
    env_payout: dict[int, Decimal] = {}
    names_from_details: dict[int, str] = {}

    for tx in transactions:
        if not is_actual(tx):
            continue
        day = _parse_day(tx.get("op_date"))
        if day is None or not start <= day <= end:
            continue

        kind = tx.get("kind")
        amount = to_money(tx.get("amount") or 0)
        bucket = by_day.setdefault(day, _zero_day())

        if kind == "income":
            details = _parse_details(tx.get("details"))
            allocated = ZERO

            for alloc in details.get("allocations") or []:
                part = to_money(alloc.get("amount") or 0)
                if part <= 0:
                    continue
                allocated += part
                raw_id = alloc.get("envelope_id")
                if raw_id is not None:
                    env_id = int(raw_id)
                    env_alloc[env_id] = env_alloc.get(env_id, ZERO) + part
                    if alloc.get("name"):
                        names_from_details.setdefault(env_id, str(alloc["name"]))

            if "hand_cash" in details:
                hand = to_money(details["hand_cash"])
            else:
                hand = amount - allocated
            hand = max(hand, ZERO)

            counts["income"] += 1
            for key, value in (("income", amount), ("allocated", allocated), ("hand_cash", hand)):
                totals[key] += value
                bucket[key] += value

        elif kind == "payout":
            counts["payouts"] += 1
            totals["payouts"] += amount
            bucket["payouts"] += amount
            if tx.get("envelope_id") is not None:
                env_id = int(tx["envelope_id"])
                env_payout[env_id] = env_payout.get(env_id, ZERO) + amount

    return {
        "totals": totals,
        "counts": counts,
        "by_day": by_day,
        "env_alloc": env_alloc,
        "env_payout": env_payout,
        "names": names_from_details,
    }


def _env_name(env_id: int, env_names: dict[int, str], fallback: dict[int, str]) -> str:
    if env_id in env_names:
        return env_names[env_id]
    if env_id in fallback:
        return fallback[env_id]
    return DELETED_ENVELOPE_LABEL


def _pct_change(current: Decimal, previous: Decimal) -> Optional[str]:
    """Відсоток зміни. Якщо база порівняння нульова, зміну у відсотках не рахуємо."""
    if previous <= 0:
        return None
    pct = (current - previous) * 100 / previous
    return str(pct.quantize(PCT_STEP, rounding=ROUND_HALF_UP))


def _share(part: Decimal, whole: Decimal) -> Optional[str]:
    if whole <= 0:
        return None
    return str((part * 100 / whole).quantize(PCT_STEP, rounding=ROUND_HALF_UP))


def _compare(key: str, current: Decimal, previous: Decimal) -> dict[str, Any]:
    delta = current - previous
    return {
        "key": key,
        "label": METRIC_LABELS[key],
        "current": str(to_money(current)),
        "previous": str(to_money(previous)),
        "delta": str(to_money(delta)),
        "pct": _pct_change(current, previous),
        "inverted": key in INVERTED_METRICS,
    }


def _day_point(pair: tuple[date, Decimal]) -> dict[str, str]:
    return {"date": pair[0].isoformat(), "income": str(to_money(pair[1]))}


def _extreme_days(by_day: dict[date, dict[str, Decimal]]) -> tuple[Optional[dict], Optional[dict]]:
    """Найкращий і найслабший день серед днів, де була виручка (>0)."""
    with_income = sorted((d, v["income"]) for d, v in by_day.items() if v["income"] > 0)
    if not with_income:
        return None, None
    best = max(with_income, key=lambda p: p[1])
    weakest = min(with_income, key=lambda p: p[1])
    return _day_point(best), _day_point(weakest)


def _month_keys(start: date, end: date) -> list[str]:
    keys: list[str] = []
    year, month = start.year, start.month
    while (year, month) <= (end.year, end.month):
        keys.append(f"{year:04d}-{month:02d}")
        month += 1
        if month == 13:
            year, month = year + 1, 1
    return keys


def _point(key: str, values: dict[str, Decimal]) -> dict[str, str]:
    return {"key": key, **{name: str(to_money(v)) for name, v in values.items()}}


def _dynamics(by_day: dict[date, dict[str, Decimal]], start: date, end: date, bucket: str) -> dict[str, Any]:
    """Денна динаміка для тижня і місяця, помісячна для року. Порожні точки заповнюються нулями."""
    if bucket == "day":
        points = []
        cursor = start
        while cursor <= end:
            points.append(_point(cursor.isoformat(), by_day.get(cursor) or _zero_day()))
            cursor += timedelta(days=1)
        return {"bucket": "day", "points": points}

    grouped = {key: _zero_day() for key in _month_keys(start, end)}
    for day, values in by_day.items():
        key = f"{day.year:04d}-{day.month:02d}"
        for name in values:
            grouped[key][name] += values[name]
    return {"bucket": "month", "points": [_point(k, v) for k, v in grouped.items()]}


def compute_analytics(
    transactions: list[dict[str, Any]],
    envelopes: list[dict[str, Any]],
    period: str,
    today: date,
) -> dict[str, Any]:
    if not is_valid_period(period):
        raise ValueError(f"Невідомий період: {period}")

    win = period_windows(period, today)
    days = win["days"]
    cur_start, cur_end = win["current"]
    prev_start, prev_end = win["previous"]

    env_names = {int(e["id"]): str(e["name"]) for e in envelopes}
    cur = _aggregate(transactions, cur_start, cur_end)
    prev = _aggregate(transactions, prev_start, prev_end)
    names_fallback = {**prev["names"], **cur["names"]}

    income = cur["totals"]["income"]
    prev_income = prev["totals"]["income"]
    active_days = sum(1 for v in cur["by_day"].values() if v["income"] > 0)

    avg_now = to_money(income / days)
    avg_prev = to_money(prev_income / days)
    best, weakest = _extreme_days(cur["by_day"])

    metrics = {
        key: _compare(key, cur["totals"][key], prev["totals"][key])
        for key in METRIC_LABELS
    }

    rows: list[dict[str, Any]] = []
    for env_id in set(cur["env_alloc"]) | set(cur["env_payout"]):
        allocated = cur["env_alloc"].get(env_id, ZERO)
        rows.append({
            "id": env_id,
            "name": _env_name(env_id, env_names, names_fallback),
            "allocated": str(to_money(allocated)),
            "share_pct": _share(allocated, income),
            "payouts": str(to_money(cur["env_payout"].get(env_id, ZERO))),
        })
    rows.sort(key=lambda r: (-Decimal(r["allocated"]), r["name"]))

    hand = cur["totals"]["hand_cash"]
    rows.append({
        "id": None,
        "name": HAND_CASH_LABEL,
        "allocated": str(to_money(hand)),
        "share_pct": _share(hand, income),
        "payouts": None,
    })

    return {
        "period": period,
        "label": PERIODS[period]["label"],
        "today": today.isoformat(),
        "days": days,
        "range": {"from": cur_start.isoformat(), "to": cur_end.isoformat()},
        "previous_range": {"from": prev_start.isoformat(), "to": prev_end.isoformat()},
        "active_days": active_days,
        "days_without_income": days - active_days,
        "income_count": cur["counts"]["income"],
        "payout_count": cur["counts"]["payouts"],
        "metrics": metrics,
        "averages": {
            "per_day": {
                "current": str(avg_now),
                "previous": str(avg_prev),
                "pct": _pct_change(avg_now, avg_prev),
            },
            "per_active_day": str(to_money(income / active_days)) if active_days else None,
        },
        "best_day": best,
        "weakest_day": weakest,
        "dynamics": _dynamics(cur["by_day"], cur_start, cur_end, PERIODS[period]["bucket"]),
        "envelopes": rows,
    }
"""
ШІ-помічник розподілу: рекомендовані відсотки, підказки та контрольний розрахунок.

Розподіл відповідальності:
  - усі числа (відсотки, ліміти, темп, суми, залишок «на руки») рахує Python через Decimal;
  - мовна модель (якщо задано ANTHROPIC_API_KEY) лише пише короткі підказки на основі
    вже обчислених чисел і не може їх змінити;
  - без ключа або при збої запиту працює детермінована евристика (fallback).

Модуль не імпортує БД і FastAPI: на вхід — словники з даними, на вихід — JSON-сумісні
словники. Це спрощує перенос на Swift/iOS.
"""

from __future__ import annotations

import asyncio
import json
import os
import urllib.request
from decimal import ROUND_CEILING, ROUND_HALF_UP, Decimal
from typing import Any, Optional

from splitter import ZERO, calculate_split, to_decimal, to_money

HUNDRED = Decimal("100")
ONE = Decimal("1")

ADJUSTABLE_TYPES = {"percent", "cap_target"}
PROTECTED_STATUSES = {"at_risk", "overdue"}
MAX_PCT_PER_ENVELOPE = Decimal("60")
CALM_REDUCTION_PP = Decimal("2")
RISK_EXTRA_PP = Decimal("3")
LOW_HAND_WARNING_PCT = Decimal("10")
RHYTHM_LOW_ACTIVITY = Decimal("0.4")
PRESET_TOLERANCE = Decimal("0.15")
CONTROL_SAMPLE_INCOME = Decimal("2000")

MAX_TIPS = 6
MAX_NOTE_LEN = 300
MAX_TIP_LEN = 200

INTENT_KEYWORDS = {
    "risk": ("ризик", "підтяг", "дожим", "встигн", "дедлайн"),
    "hand": ("на руки", "вільні гроші"),
    "calm": ("спокій", "повільн", "легк", "без тиску"),
}

ANTHROPIC_URL = "https://api.anthropic.com/v1/messages"
ANTHROPIC_VERSION = "2023-06-01"
DEFAULT_MODEL = "claude-haiku-5-5"
LLM_TIMEOUT_SEC = 15
LLM_MAX_TOKENS = 600

SYSTEM_PROMPT = (
    "Ти — помічник з особистих фінансів для ведення конвертів. Відповідай українською. "
    "Усі числа вже обчислено застосунком: не вигадуй нових, не переобчислюй і не пропонуй "
    "інших відсотків. Поверни ЛИШЕ JSON-масив з 2–5 короткими практичними підказками "
    f"(рядки до {MAX_TIP_LEN} символів) без пояснень поза масивом."
)


# ---------- Побажання користувача ----------

def detect_intents(note: Optional[str]) -> set[str]:
    """Проста розшифровка побажання: 'risk', 'hand' або 'calm'. Порожнє побажання — порожній набір."""
    text = (note or "").strip().lower()[:MAX_NOTE_LEN]
    if not text:
        return set()
    return {key for key, words in INTENT_KEYWORDS.items() if any(w in text for w in words)}


# ---------- Евристика відсотків ----------

def _clamp(value: Decimal, current: Decimal) -> Decimal:
    """Не піднімає відсоток понад 60%, але не зменшує вже більший відсоток користувача."""
    ceiling = max(MAX_PCT_PER_ENVELOPE, current)
    return max(ZERO, min(value, ceiling))


def _need_pct(analysis: dict[str, Any], avg_daily: Decimal) -> Optional[Decimal]:
    """Відсоток від середньої добової виручки, потрібний для строку (без округлення)."""
    need = analysis.get("need_per_day")
    if need is None or avg_daily <= ZERO:
        return None
    return to_decimal(need) * HUNDRED / avg_daily


def _initial_pct(env: dict[str, Any], avg_daily: Decimal, intents: set[str]) -> tuple[Decimal, str]:
    current = to_decimal(env.get("rule_value"))
    analysis = env.get("analysis") or {}
    status = analysis.get("status")
    calm = "calm" in intents
    risk = "risk" in intents
    hand = "hand" in intents

    if env["rule_type"] == "cap_target" and status == "done":
        return ZERO, "Ліміт набрано: відсоток звільнено для інших конвертів"

    if status == "overdue" and not calm:
        value = _clamp(current + RISK_EXTRA_PP, current)
        return value, "Строк минув: додатковий внесок, поки ціль не закрита"

    if status == "at_risk" and not calm:
        need = _need_pct(analysis, avg_daily)
        if need is None:
            bump = RISK_EXTRA_PP if risk else ZERO
            return _clamp(current + bump, current), "Ризик: недостатньо даних для точного темпу"
        target = need.to_integral_value(rounding=ROUND_CEILING)
        if risk:
            target += RISK_EXTRA_PP
        if target > MAX_PCT_PER_ENVELOPE:
            value = _clamp(MAX_PCT_PER_ENVELOPE, current)
            reason = (
                f"Ризик: для строку потрібно ~{target}% виручки, це понад ліміт "
                f"{MAX_PCT_PER_ENVELOPE}%. Потрібні зміни цілі або строку"
            )
            return value, reason
        value = _clamp(max(current, target), current)
        return value, f"Ризик: для строку потрібно ~{target}% виручки"

    if status == "on_track" and hand and not risk:
        value = max(ZERO, current - CALM_REDUCTION_PP)
        if value != current:
            return value, "Більше на руки: трохи менший відсоток"

    return current, "Без змін"


def _shrink(items: list[dict[str, Any]], amount: Decimal) -> Decimal:
    """Пропорційно зменшує відсотки групи. Повертає нескорочений залишок."""
    pool = sum((i["rec"] for i in items), ZERO)
    if amount <= ZERO or pool <= ZERO:
        return amount
    take = min(amount, pool)
    ratio = (pool - take) / pool
    for item in items:
        item["rec"] = to_money(item["rec"] * ratio)
    return amount - take


def _settle_rounding(changes: list[dict[str, Any]]) -> None:
    """Прибирає копійкову похибку округлення, щоб сума рівно не перевищувала 100."""
    if not changes:
        return
    diff = sum((c["rec"] for c in changes), ZERO) - HUNDRED
    if diff <= ZERO:
        return
    largest = max(changes, key=lambda c: c["rec"])
    largest["rec"] = max(ZERO, to_money(largest["rec"] - diff))


def _fit_to_hundred(changes: list[dict[str, Any]]) -> list[str]:
    """Гарантує, що сума рекомендованих відсотків не перевищує 100. Спочатку зменшує конверти без ризику."""
    for c in changes:
        c["rec"] = to_money(c["rec"])

    total = sum((c["rec"] for c in changes), ZERO)
    if total <= HUNDRED:
        return []

    over = total - HUNDRED
    protected = [c for c in changes if c["status"] in PROTECTED_STATUSES]
    flexible = [c for c in changes if c["status"] not in PROTECTED_STATUSES]

    warnings = ["Сума відсотків перевищувала 100%: зменшено конверти без ризику."]
    left = _shrink(flexible, over)
    if left > ZERO:
        _shrink(protected, left)
        warnings.append("Довелося зменшити і конверти з ризиком: перегляньте цілі або строки.")

    _settle_rounding(changes)
    return warnings


def _plan(
    envelopes: list[dict[str, Any]],
    avg_daily: Decimal,
    intents: set[str],
) -> tuple[list[dict[str, Any]], list[str]]:
    changes: list[dict[str, Any]] = []
    for env in envelopes:
        if not env.get("is_active", True) or env.get("rule_type") not in ADJUSTABLE_TYPES:
            continue
        analysis = env.get("analysis") or {}
        rec, reason = _initial_pct(env, avg_daily, intents)
        changes.append({
            "envelope_id": int(env["id"]),
            "name": str(env["name"]),
            "rule_type": env["rule_type"],
            "status": analysis.get("status"),
            "current": to_decimal(env.get("rule_value")),
            "rec": rec,
            "reason": reason,
            "need_per_period": analysis.get("need_per_period"),
            "unit": analysis.get("unit"),
        })
    warnings = _fit_to_hundred(changes)
    return changes, warnings


# ---------- Контрольний розрахунок ----------

def _split_view(income: Decimal, envelopes: list[dict[str, Any]]) -> dict[str, Any]:
    result = calculate_split(income, envelopes)
    allocations = [
        {"name": a["name"], "amount": str(to_money(a["amount"]))}
        for a in result["allocations"]
    ]
    total = sum((a["amount"] for a in result["allocations"]), ZERO) + result["hand_cash"]
    return {
        "allocations": allocations,
        "hand_cash": str(to_money(result["hand_cash"])),
        "balanced": to_money(total) == to_money(income),
    }


def _with_rules(envelopes: list[dict[str, Any]], rec_map: dict[int, Decimal]) -> list[dict[str, Any]]:
    out = []
    for env in envelopes:
        item = dict(env)
        key = int(env["id"])
        if key in rec_map:
            item["rule_value"] = str(to_money(rec_map[key]))
        out.append(item)
    return out


def _control(
    samples: list[tuple[str, Decimal]],
    envelopes: list[dict[str, Any]],
    rec_map: dict[int, Decimal],
) -> list[dict[str, Any]]:
    proposed = _with_rules(envelopes, rec_map)
    rows = []
    for label, income in samples:
        before = _split_view(income, envelopes)
        after = _split_view(income, proposed)
        delta = to_money(to_decimal(after["hand_cash"]) - to_decimal(before["hand_cash"]))
        rows.append({
            "label": label,
            "income": str(to_money(income)),
            "before": before,
            "after": after,
            "hand_delta": str(delta),
            "balanced": before["balanced"] and after["balanced"],
        })
    return rows


# ---------- Підказки (евристика) ----------

def _preset_tip(presets: list[int], avg_rec: Optional[Decimal]) -> Optional[str]:
    if not presets or avg_rec is None or avg_rec <= ZERO:
        return None
    nearest = min(presets, key=lambda p: abs(Decimal(p) - avg_rec))
    if abs(Decimal(nearest) - avg_rec) <= avg_rec * PRESET_TOLERANCE:
        return None
    suggested = (avg_rec / HUNDRED).quantize(ONE, rounding=ROUND_HALF_UP) * HUNDRED
    if suggested <= ZERO:
        return None
    return (
        f"Середня виручка ~{to_money(avg_rec)} грн далека від пресетів. "
        f"Розгляньте пресет {suggested} грн."
    )


def _rhythm_tip(rhythm: str, analytics: dict[str, Any]) -> Optional[str]:
    days = int(analytics.get("days") or 0)
    active = int(analytics.get("active_days") or 0)
    if days and rhythm == "daily" and Decimal(active) / Decimal(days) < RHYTHM_LOW_ACTIVITY:
        return (
            "Виручка надходить рідше, ніж щодня. Ритм «Щодня / за зміну» може завищувати "
            "очікування. Розгляньте «Нерегулярно / вручну»."
        )
    return None


def _heuristic_tips(
    changes: list[dict[str, Any]],
    hand_rec: Decimal,
    rhythm: str,
    analytics: dict[str, Any],
    presets: list[int],
    avg_rec: Optional[Decimal],
) -> list[str]:
    tips: list[str] = []

    for c in changes:
        if c["status"] == "overdue":
            tips.append(
                f"«{c['name']}»: строк минув, ціль не закрито. "
                "Розгляньте продовження строку або зменшення цілі."
            )
        elif c["status"] == "at_risk" and c["need_per_period"] and c["unit"]:
            tips.append(
                f"«{c['name']}»: при поточному темпі не встигаємо. "
                f"Потрібно ~{to_money(c['need_per_period'])} грн на {c['unit']}."
            )
        elif c["status"] == "done" and c["rule_type"] == "cap_target" and c["rec"] == ZERO:
            tips.append(
                f"«{c['name']}»: ліміт набрано. Відсоток перерозподілено, "
                "або збільште ціль, якщо потрібно продовжувати."
            )

    for tip in (_preset_tip(presets, avg_rec), _rhythm_tip(rhythm, analytics)):
        if tip:
            tips.append(tip)

    if hand_rec < LOW_HAND_WARNING_PCT:
        tips.append(
            f"Частка «на руки» після змін — {to_money(hand_rec)}%. "
            "Перевірте, чи вистачає вільних коштів."
        )

    if not tips:
        tips.append("Розподіл збалансований: змін не потрібно.")

    return tips[:MAX_TIPS]


# ---------- Текстові підказки від моделі (опційно) ----------

def _anthropic_key() -> Optional[str]:
    return os.environ.get("ANTHROPIC_API_KEY") or None


def _call_anthropic_sync(api_key: str, model: str, user_text: str) -> str:
    body = json.dumps({
        "model": model,
        "max_tokens": LLM_MAX_TOKENS,
        "system": SYSTEM_PROMPT,
        "messages": [{"role": "user", "content": user_text}],
    }).encode("utf-8")
    req = urllib.request.Request(
        ANTHROPIC_URL,
        data=body,
        method="POST",
        headers={
            "content-type": "application/json",
            "x-api-key": api_key,
            "anthropic-version": ANTHROPIC_VERSION,
        },
    )
    with urllib.request.urlopen(req, timeout=LLM_TIMEOUT_SEC) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    return "".join(
        block.get("text", "")
        for block in data.get("content", [])
        if block.get("type") == "text"
    )


def parse_tips(text: str) -> Optional[list[str]]:
    """Витягує JSON-масив рядків з відповіді моделі. Некоректне — None (fallback)."""
    start, end = text.find("["), text.rfind("]")
    if start == -1 or end <= start:
        return None
    try:
        raw = json.loads(text[start:end + 1])
    except ValueError:
        return None
    if not isinstance(raw, list):
        return None
    tips = [str(x).strip()[:MAX_TIP_LEN] for x in raw if isinstance(x, str) and x.strip()]
    return tips[:MAX_TIPS] or None


async def enhance_tips(context: dict[str, Any]) -> Optional[list[str]]:
    """Повертає підказки від моделі або None. Будь-який збій не має валити сервер."""
    key = _anthropic_key()
    if not key:
        return None
    model = os.environ.get("ANTHROPIC_MODEL", DEFAULT_MODEL)
    try:
        text = await asyncio.to_thread(
            _call_anthropic_sync, key, model, json.dumps(context, ensure_ascii=False)
        )
        return parse_tips(text)
    except Exception:  # noqa: BLE001 — мережа, ліміти, невалідний JSON: повертаємось до евристики
        return None


# ---------- Головна функція ----------

def _serialize_change(c: dict[str, Any]) -> dict[str, Any]:
    current = to_money(c["current"])
    rec = to_money(c["rec"])
    return {
        "envelope_id": c["envelope_id"],
        "name": c["name"],
        "rule_type": c["rule_type"],
        "status": c["status"],
        "current_pct": str(current),
        "recommended_pct": str(rec),
        "delta_pp": str(to_money(rec - current)),
        "reason": c["reason"],
    }


async def build_recommendation(
    envelopes: list[dict[str, Any]],
    analytics: dict[str, Any],
    settings: dict[str, Any],
    rhythm: str,
    note: Optional[str] = None,
) -> dict[str, Any]:
    """
    envelopes — конверти з полем analysis (як у /api/state, з _envelope_view).
    analytics — результат compute_analytics за обраний період.
    settings  — {"income_presets": [...]}.
    """
    intents = detect_intents(note)
    presets = [int(p) for p in settings.get("income_presets") or []]

    income = to_decimal(analytics["metrics"]["income"]["current"])
    days = int(analytics.get("days") or 0)
    income_count = int(analytics.get("income_count") or 0)
    avg_daily = income / Decimal(days) if days else ZERO
    avg_rec = to_money(income / Decimal(income_count)) if income_count and income > ZERO else None

    changes, warnings = _plan(envelopes, avg_daily, intents)
    rec_map = {c["envelope_id"]: c["rec"] for c in changes}

    current_total = sum((to_money(c["current"]) for c in changes), ZERO)
    rec_total = sum((to_money(c["rec"]) for c in changes), ZERO)
    hand_cur = max(ZERO, HUNDRED - current_total)
    hand_rec = max(ZERO, HUNDRED - rec_total)

    samples = [(f"Виручка {CONTROL_SAMPLE_INCOME} грн", CONTROL_SAMPLE_INCOME)]
    if avg_rec and avg_rec != CONTROL_SAMPLE_INCOME:
        samples.append(("Середня виручка за період", avg_rec))
    control = _control(samples, envelopes, rec_map)

    heuristic = _heuristic_tips(changes, hand_rec, rhythm, analytics, presets, avg_rec)

    context = {
        "period": analytics.get("label"),
        "rhythm": rhythm,
        "presets": presets,
        "average_income": str(avg_rec) if avg_rec else None,
        "envelopes": [
            {
                "name": c["name"],
                "status": c["status"],
                "current_pct": str(to_money(c["current"])),
                "recommended_pct": str(to_money(c["rec"])),
                "reason": c["reason"],
            }
            for c in changes
        ],
        "hand_share_pct": {"current": str(to_money(hand_cur)), "recommended": str(to_money(hand_rec))},
        "control": [{"income": s["income"], "hand_delta": s["hand_delta"]} for s in control],
        "user_wish": note,
        "heuristic_tips": heuristic,
    }
    llm = await enhance_tips(context)

    return {
        "period": analytics.get("period"),
        "label": analytics.get("label"),
        "range": analytics.get("range"),
        "intents": sorted(intents),
        "rhythm": rhythm,
        "presets": presets,
        "source": "llm" if llm else "heuristic",
        "llm_configured": _anthropic_key() is not None,
        "changes": [_serialize_change(c) for c in changes],
        "totals": {
            "current_pct": str(to_money(current_total)),
            "recommended_pct": str(to_money(rec_total)),
        },
        "hand_share": {
            "current_pct": str(to_money(hand_cur)),
            "recommended_pct": str(to_money(hand_rec)),
        },
        "control": control,
        "tips": llm or heuristic,
        "warnings": warnings,
    }


# ---------- Перевірка змін перед записом ----------

def validate_apply(
    envelopes: list[dict[str, Any]],
    changes: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], Decimal]]:
    """
    Перевіряє зміни відсотків перед записом у БД. Повертає пари (конверт, нове значення).
    Порушення — ValueError з текстом для користувача.
    """
    by_id = {int(e["id"]): e for e in envelopes}
    seen: set[int] = set()
    plan: list[tuple[dict[str, Any], Decimal]] = []

    for ch in changes:
        env_id = int(ch["envelope_id"])
        if env_id in seen:
            raise ValueError("Дублікат конверта у змінах")
        seen.add(env_id)

        env = by_id.get(env_id)
        if env is None:
            raise ValueError(f"Конверт {env_id} не знайдено")
        if env.get("rule_type") not in ADJUSTABLE_TYPES:
            raise ValueError(f"«{env['name']}»: відсоток не змінюється для цього типу правила")

        value = to_money(ch["rule_value"])
        if value < ZERO or value > HUNDRED:
            raise ValueError(f"«{env['name']}»: відсоток має бути від 0 до 100")
        plan.append((env, value))

    new_values = {
        int(e["id"]): to_decimal(e["rule_value"])
        for e in envelopes
        if e.get("rule_type") in ADJUSTABLE_TYPES
    }
    for env, value in plan:
        new_values[int(env["id"])] = value

    total = sum(new_values.values(), ZERO)
    if total > HUNDRED:
        raise ValueError(f"Сума відсотків після застосування {to_money(total)}% перевищує 100%")

    return plan
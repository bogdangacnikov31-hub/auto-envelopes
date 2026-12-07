"""FastAPI-сервер: головна сторінка, API конвертів, планування, журнал і скасування."""

import os
import json
from collections import Counter
from contextlib import asynccontextmanager
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Literal, Optional

import asyncpg
import uvicorn
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator, model_validator

from analytics import PERIODS, compute_analytics, earliest_day
from ai_assistant import build_recommendation, validate_apply
from database import (
    add_transaction,
    authenticate_user,
    close_pool,
    create_envelope,
    create_session,
    create_user,
    delete_envelope,
    delete_session,
    fetch_envelope,
    fetch_envelopes,
    fetch_income_history,
    fetch_last_income_date,
    fetch_recent_transactions,
    fetch_transactions_since,
    get_db,
    get_hand_cash,
    get_setting,
    get_user_by_token,
    init_db,
    next_priority,
    set_hand_cash,
    set_setting,
    update_envelope_amount,
    update_envelope_fields,
    fetch_distribution_rules,
    save_distribution_rules,
)
from ledger import (
    LedgerError,
    UNDO_LABELS,
    apply_distribution_rules,
    quick_expense_entry,
    transfer_envelope_funds,
    undo_last,
)
from planner import (
    DEFAULT_PRESETS,
    DEFAULT_RHYTHM,
    RHYTHMS,
    analyze_envelope,
    is_valid_rhythm,
    observation_window,
    pace_by_envelope,
    rhythm_hint,
)
from splitter import ZERO, calculate_split, to_money

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"

RuleType = Literal["percent", "fixed", "cap_target"]


@asynccontextmanager
async def lifespan(_: FastAPI):
    await init_db()
    try:
        yield
    finally:
        await close_pool()


app = FastAPI(title="Envelope Splitter", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


# ---------- Схеми запитів ----------

class AuthIn(BaseModel):
    username: str = Field(min_length=2, max_length=32)
    password: str = Field(min_length=4, max_length=128)

    @field_validator("username")
    @classmethod
    def clean_username(cls, value: str) -> str:
        val = value.strip()
        if not val or any(ch.isspace() for ch in val):
            raise ValueError("Логін має бути без пробілів")
        return val


class IncomeIn(BaseModel):
    amount: Decimal = Field(gt=0, le=Decimal("100000000"))


class EnvelopeIn(BaseModel):
    name: str = Field(min_length=1, max_length=60)
    rule_type: RuleType
    rule_value: Decimal = Field(ge=0)
    target_amount: Optional[Decimal] = Field(default=None, ge=0)
    current_amount: Decimal = Field(default=Decimal("0"), ge=0)
    priority: Optional[int] = Field(default=None, ge=1, le=10_000)
    deadline: Optional[date] = None

    @field_validator("name")
    @classmethod
    def strip_name(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("Назва не може бути порожньою")
        return value

    @model_validator(mode="after")
    def check_rules(self):
        if self.rule_type in ("percent", "cap_target") and self.rule_value > 100:
            raise ValueError("Відсоток не може перевищувати 100")
        has_target = bool(self.target_amount and self.target_amount > 0)
        if self.rule_type == "cap_target" and not has_target:
            raise ValueError("Для правила з лімітом потрібна цільова сума")
        if self.deadline and not has_target:
            raise ValueError("Для дедлайну потрібна цільова сума")
        if self.deadline and self.deadline < date.today():
            raise ValueError("Дедлайн не може бути в минулому")
        return self


class RuleItemIn(BaseModel):
    envelope_id: int
    percent: Decimal = Field(ge=0, le=Decimal("100"))


class SaveRulesIn(BaseModel):
    rules: list[RuleItemIn]


class DistributeIncomeIn(BaseModel):
    amount: Decimal = Field(gt=0, le=Decimal("100000000"))
    note: str = Field(default="Авторозподіл доходу", max_length=120)


class TransferFundsIn(BaseModel):
    from_envelope_id: int
    to_envelope_id: int
    amount: Decimal = Field(gt=0, le=Decimal("100000000"))
    note: str = Field(default="Переказ між конвертами", max_length=120)


class QuickExpenseIn(BaseModel):
    text: str = Field(min_length=1, max_length=300)
    envelope_id: Optional[int] = None
    source: Literal["envelope", "hand_cash"] = "envelope"


class EnvelopeUpdate(BaseModel):
    """Часткове оновлення цілі та дедлайну. Передане null очищає поле."""
    target_amount: Optional[Decimal] = Field(default=None, ge=0)
    deadline: Optional[date] = None


class PayoutIn(BaseModel):
    amount: Decimal = Field(gt=0)
    note: Optional[str] = Field(default=None, max_length=120)


class SettingsIn(BaseModel):
    income_rhythm: Optional[str] = None
    income_presets: Optional[list[int]] = None

    @field_validator("income_rhythm")
    @classmethod
    def check_rhythm(cls, value: Optional[str]) -> Optional[str]:
        if value is not None and not is_valid_rhythm(value):
            raise ValueError("Невідомий ритм доходу")
        return value

    @field_validator("income_presets")
    @classmethod
    def check_presets(cls, value: Optional[list[int]]) -> Optional[list[int]]:
        if value is None:
            return value
        if not 1 <= len(value) <= 8:
            raise ValueError("Потрібно від 1 до 8 пресетів")
        if any(p <= 0 or p > 1_000_000 for p in value):
            raise ValueError("Пресети мають бути від 1 до 1 000 000")
        return sorted(set(value))


class AiRecommendIn(BaseModel):
    period: Literal["week", "month", "year"] = "month"
    note: Optional[str] = Field(default=None, max_length=300)


class AiChangeIn(BaseModel):
    envelope_id: int
    rule_value: Decimal = Field(ge=0, le=100)


class AiApplyIn(BaseModel):
    changes: list[AiChangeIn] = Field(min_length=1, max_length=20)


# ---------- Авторизація та допоміжні функції ----------

def _extract_token(authorization: Optional[str]) -> Optional[str]:
    if not authorization:
        return None
    parts = authorization.strip().split(" ", 1)
    if len(parts) == 2 and parts[0].lower() == "bearer":
        return parts[1].strip()
    return authorization.strip()


async def get_current_user(authorization: Optional[str] = Header(default=None)) -> dict:
    token = _extract_token(authorization)
    if not token:
        raise HTTPException(status_code=401, detail="Потрібен вхід в акаунт")
    async with get_db() as db:
        user = await get_user_by_token(db, token)
    if user is None:
        raise HTTPException(status_code=401, detail="Сесія недійсна або прострочена")
    return user


def envelope_out(row: dict) -> dict:
    target = row["target_amount"]
    return {
        "id": row["id"],
        "name": row["name"],
        "rule_type": row["rule_type"],
        "rule_value": str(to_money(row["rule_value"])),
        "target_amount": str(to_money(target)) if target is not None else None,
        "current_amount": str(to_money(row["current_amount"])),
        "priority": row["priority"],
        "is_active": bool(row["is_active"]),
        "deadline": row.get("deadline"),
    }


def build_check(result: dict) -> dict:
    return {
        "income": str(result["income"]),
        "allocations": [
            {
                "envelope_id": a["envelope_id"],
                "name": a["name"],
                "rule_type": a["rule_type"],
                "amount": str(a["amount"]),
            }
            for a in result["allocations"]
        ],
        "total_allocated": str(result["total_allocated"]),
        "hand_cash": str(result["hand_cash"]),
    }


async def _load_settings(db, user_id: int) -> dict:
    rhythm = await get_setting(db, user_id, "income_rhythm", DEFAULT_RHYTHM)
    if not is_valid_rhythm(rhythm):
        rhythm = DEFAULT_RHYTHM
    raw_presets = await get_setting(db, user_id, "income_presets", None)
    presets = json.loads(raw_presets) if raw_presets else list(DEFAULT_PRESETS)
    return {"income_rhythm": rhythm, "income_presets": presets}


async def _planning_snapshot(db, user_id: int, today: date) -> dict:
    """Збирає дані для планування користувача: ритм, фактичний темп за вікно, дату останньої виручки."""
    settings = await _load_settings(db, user_id)
    rhythm = settings["income_rhythm"]
    window = observation_window(rhythm)
    since = (today - timedelta(days=window - 1)).isoformat()

    history = []
    for op_date, details in await fetch_income_history(db, user_id, since):
        allocations = {}
        for alloc in json.loads(details or "{}").get("allocations", []):
            if alloc.get("envelope_id") is not None:
                allocations[int(alloc["envelope_id"])] = to_money(alloc["amount"])
        history.append((date.fromisoformat(op_date), allocations))

    last = await fetch_last_income_date(db, user_id)
    return {
        "settings": settings,
        "rhythm": rhythm,
        "pace": pace_by_envelope(history, today, window),
        "last_income": date.fromisoformat(last) if last else None,
    }


def _envelope_view(row: dict, today: date, plan: dict) -> dict:
    out = envelope_out(row)
    daily_rate = plan["pace"].get(row["id"], ZERO)
    out["analysis"] = analyze_envelope(row, today, daily_rate, plan["rhythm"])
    return out


def _positive_or_none(value: Optional[Decimal]) -> Optional[Decimal]:
    return value if value is not None and value > 0 else None


# ---------- Маршрути авторизації ----------

@app.post("/api/auth/register")
async def register(payload: AuthIn):
    async with get_db() as db:
        try:
            user = await create_user(db, payload.username, payload.password)
        except asyncpg.UniqueViolationError:
            raise HTTPException(status_code=409, detail="Такий логін уже зайнятий")
        token = await create_session(db, user["id"])
    return {"token": token, "user": {"id": user["id"], "username": user["username"]}}


@app.post("/api/auth/login")
async def login(payload: AuthIn):
    async with get_db() as db:
        user = await authenticate_user(db, payload.username, payload.password)
        if user is None:
            raise HTTPException(status_code=401, detail="Невірний логін або пароль")
        token = await create_session(db, user["id"])
    return {"token": token, "user": {"id": user["id"], "username": user["username"]}}


@app.post("/api/auth/logout")
async def logout(authorization: Optional[str] = Header(default=None)):
    token = _extract_token(authorization)
    if token:
        async with get_db() as db:
            await delete_session(db, token)
    return {"ok": True}


@app.get("/api/auth/me")
async def me(user: dict = Depends(get_current_user)):
    return {"user": {"id": user["id"], "username": user["username"]}}


# ---------- Основні маршрути ----------

@app.get("/")
async def index():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/state")
async def get_state(user: dict = Depends(get_current_user)):
    user_id = user["id"]
    today = date.today()
    async with get_db() as db:
        envelopes = await fetch_envelopes(db, user_id)
        hand_cash = await get_hand_cash(db, user_id)
        transactions = await fetch_recent_transactions(db, user_id, limit=15)
        plan = await _planning_snapshot(db, user_id, today)

    return {
        "user": {"id": user_id, "username": user["username"]},
        "hand_cash": str(hand_cash),
        "envelopes": [_envelope_view(e, today, plan) for e in envelopes],
        "transactions": transactions,
        "settings": {
            "income_rhythm": plan["rhythm"],
            "income_presets": plan["settings"]["income_presets"],
        },
        "rhythms": [{"key": k, "label": v["label"]} for k, v in RHYTHMS.items()],
        "hint": rhythm_hint(plan["rhythm"], plan["last_income"], today),
    }


@app.post("/api/income")
async def add_income(payload: IncomeIn, user: dict = Depends(get_current_user)):
    user_id = user["id"]
    today = date.today()
    async with get_db() as db:
        envelopes = await fetch_envelopes(db, user_id, only_active=True)

        try:
            result = calculate_split(payload.amount, envelopes)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        by_id = {env["id"]: env for env in envelopes}
        for alloc in result["allocations"]:
            if alloc["amount"] <= 0:
                continue
            env = by_id[alloc["envelope_id"]]
            new_total = to_money(env["current_amount"]) + alloc["amount"]
            await update_envelope_amount(db, user_id, env["id"], new_total)

        hand_cash = await get_hand_cash(db, user_id)
        await set_hand_cash(db, user_id, hand_cash + result["hand_cash"])

        check = build_check(result)
        await add_transaction(
            db,
            user_id=user_id,
            kind="income",
            amount=result["income"],
            description="Розподіл виручки",
            details=json.dumps(check, ensure_ascii=False),
            op_date=today.isoformat(),
        )

    return check


@app.post("/api/envelopes")
async def create_new_envelope(payload: EnvelopeIn, user: dict = Depends(get_current_user)):
    user_id = user["id"]
    today = date.today()
    target = _positive_or_none(payload.target_amount)
    async with get_db() as db:
        priority = payload.priority if payload.priority is not None else await next_priority(db, user_id)
        env_id = await create_envelope(
            db,
            user_id=user_id,
            name=payload.name,
            rule_type=payload.rule_type,
            rule_value=payload.rule_value,
            target_amount=target,
            current_amount=payload.current_amount,
            priority=priority,
            deadline=payload.deadline,
        )
        await add_transaction(
            db,
            user_id=user_id,
            kind="envelope_created",
            amount=Decimal("0"),
            envelope_id=env_id,
            description=f"Створено конверт «{payload.name}»",
            op_date=today.isoformat(),
        )
        env = await fetch_envelope(db, user_id, env_id)

    return envelope_out(env)


@app.patch("/api/envelopes/{env_id}")
async def update_envelope(
    env_id: int,
    payload: EnvelopeUpdate,
    user: dict = Depends(get_current_user),
):
    user_id = user["id"]
    changes = payload.model_dump(exclude_unset=True)
    if not changes:
        raise HTTPException(status_code=400, detail="Немає змін")
    today = date.today()

    async with get_db() as db:
        env = await fetch_envelope(db, user_id, env_id)
        if env is None:
            raise HTTPException(status_code=404, detail="Конверт не знайдено")

        if "target_amount" in changes:
            new_target = _positive_or_none(changes["target_amount"])
        else:
            current_target = env["target_amount"]
            new_target = _positive_or_none(to_money(current_target)) if current_target is not None else None

        if "deadline" in changes:
            new_deadline = changes["deadline"]
        else:
            new_deadline = date.fromisoformat(env["deadline"]) if env.get("deadline") else None

        if new_deadline and new_target is None:
            raise HTTPException(status_code=400, detail="Для дедлайну потрібна цільова сума")
        if "deadline" in changes and new_deadline and new_deadline < today:
            raise HTTPException(status_code=400, detail="Дедлайн не може бути в минулому")

        fields: dict[str, Optional[str]] = {}
        if "target_amount" in changes:
            fields["target_amount"] = str(to_money(new_target)) if new_target is not None else None
        if "deadline" in changes:
            fields["deadline"] = new_deadline.isoformat() if new_deadline else None

        before = {"target_amount": env["target_amount"], "deadline": env.get("deadline")}
        await update_envelope_fields(db, user_id, env_id, fields)
        await add_transaction(
            db,
            user_id=user_id,
            kind="envelope_updated",
            amount=Decimal("0"),
            envelope_id=env_id,
            description=f"Оновлено конверт «{env['name']}»",
            op_date=today.isoformat(),
            undo_data={"before": before},
        )
        env = await fetch_envelope(db, user_id, env_id)

    return envelope_out(env)


@app.post("/api/envelopes/{env_id}/payout")
async def payout_from_envelope(
    env_id: int,
    payload: PayoutIn,
    user: dict = Depends(get_current_user),
):
    user_id = user["id"]
    today = date.today()
    async with get_db() as db:
        env = await fetch_envelope(db, user_id, env_id)
        if env is None:
            raise HTTPException(status_code=404, detail="Конверт не знайдено")

        current = to_money(env["current_amount"])
        amount = to_money(payload.amount)
        if amount > current:
            raise HTTPException(
                status_code=400,
                detail=f"Недостатньо коштів у конверті (доступно {current} грн)",
            )

        await update_envelope_amount(db, user_id, env_id, current - amount)
        await add_transaction(
            db,
            user_id=user_id,
            kind="payout",
            amount=amount,
            envelope_id=env_id,
            description=payload.note,
            op_date=today.isoformat(),
        )
        env = await fetch_envelope(db, user_id, env_id)

    return {"envelope": envelope_out(env)}


@app.delete("/api/envelopes/{env_id}")
async def remove_envelope(env_id: int, user: dict = Depends(get_current_user)):
    user_id = user["id"]
    today = date.today()
    async with get_db() as db:
        env = await fetch_envelope(db, user_id, env_id)
        if env is None:
            raise HTTPException(status_code=404, detail="Конверт не знайдено")

        leftover = to_money(env["current_amount"])
        hand_cash = await get_hand_cash(db, user_id)
        if leftover > 0:
            hand_cash += leftover
            await set_hand_cash(db, user_id, hand_cash)

        await delete_envelope(db, user_id, env_id)

        description = f"Конверт «{env['name']}» видалено"
        if leftover > 0:
            description += ", залишок повернуто на руки"
        await add_transaction(
            db,
            user_id=user_id,
            kind="envelope_deleted",
            amount=leftover,
            description=description,
            op_date=today.isoformat(),
            undo_data={"envelope": env},
        )

    return {"ok": True, "hand_cash": str(hand_cash)}


@app.get("/api/calendar")
async def get_calendar(user: dict = Depends(get_current_user)):
    user_id = user["id"]
    today = date.today()
    async with get_db() as db:
        envelopes = await fetch_envelopes(db, user_id, only_active=True)
        plan = await _planning_snapshot(db, user_id, today)

    items = []
    for env in envelopes:
        view = _envelope_view(env, today, plan)
        if view["analysis"] is None:
            continue
        items.append({"id": view["id"], "name": view["name"], "analysis": view["analysis"]})

    items.sort(key=lambda i: (i["analysis"]["deadline"], i["id"]))
    summary = Counter(i["analysis"]["status"] for i in items)
    return {
        "today": today.isoformat(),
        "rhythm": plan["rhythm"],
        "items": items,
        "summary": dict(summary),
    }


@app.get("/api/settings")
async def get_settings(user: dict = Depends(get_current_user)):
    async with get_db() as db:
        return await _load_settings(db, user["id"])


@app.put("/api/settings")
async def put_settings(payload: SettingsIn, user: dict = Depends(get_current_user)):
    user_id = user["id"]
    async with get_db() as db:
        if payload.income_rhythm is not None:
            await set_setting(db, user_id, "income_rhythm", payload.income_rhythm)
        if payload.income_presets is not None:
            await set_setting(db, user_id, "income_presets", json.dumps(payload.income_presets))
        return await _load_settings(db, user["id"])


@app.post("/api/undo")
async def undo(user: dict = Depends(get_current_user)):
    async with get_db() as db:
        try:
            result = await undo_last(db, user["id"], date.today())
        except LedgerError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
    return result


@app.get("/api/analytics")
async def get_analytics(period: str = "week", user: dict = Depends(get_current_user)):
    if period not in PERIODS:
        raise HTTPException(status_code=400, detail="Період: week, month або year")

    user_id = user["id"]
    today = date.today()
    since = earliest_day(period, today).isoformat()
    async with get_db() as db:
        envelopes = await fetch_envelopes(db, user_id)
        transactions = await fetch_transactions_since(db, user_id, since)

    return compute_analytics(transactions, envelopes, period, today)


# ---------- ШІ-помічник ----------

@app.post("/api/ai/recommend")
async def ai_recommend(payload: AiRecommendIn, user: dict = Depends(get_current_user)):
    user_id = user["id"]
    today = date.today()
    since = earliest_day(payload.period, today).isoformat()
    async with get_db() as db:
        envelopes = await fetch_envelopes(db, user_id)
        plan = await _planning_snapshot(db, user_id, today)
        transactions = await fetch_transactions_since(db, user_id, since)
    views = [_envelope_view(e, today, plan) for e in envelopes]
    analytics = compute_analytics(transactions, envelopes, payload.period, today)
    note = payload.note.strip() if payload.note else None
    return await build_recommendation(
        envelopes=views,
        analytics=analytics,
        settings=plan["settings"],
        rhythm=plan["rhythm"],
        note=note or None,
    )


@app.post("/api/ai/apply")
async def ai_apply(payload: AiApplyIn, user: dict = Depends(get_current_user)):
    user_id = user["id"]
    today = date.today()
    async with get_db() as db:
        envelopes = await fetch_envelopes(db, user_id)
        try:
            plan = validate_apply(envelopes, [c.model_dump() for c in payload.changes])
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        applied = []
        for env, new_value in plan:
            old_value = to_money(env["rule_value"])
            if new_value == old_value:
                continue
            await update_envelope_fields(db, user_id, env["id"], {"rule_value": str(new_value)})
            await add_transaction(
                db,
                user_id=user_id,
                kind="envelope_updated",
                amount=Decimal("0"),
                envelope_id=env["id"],
                description=f"ШІ: відсоток «{env['name']}» {old_value}% → {new_value}%",
                op_date=today.isoformat(),
                undo_data={"before": {"rule_value": str(old_value)}},
            )
            applied.append({
                "envelope_id": env["id"],
                "name": env["name"],
                "old": str(old_value),
                "new": str(new_value),
            })
    return {"applied": applied, "count": len(applied)}


@app.get("/api/rules")
async def api_get_rules(current_user: dict = Depends(get_current_user)):
    async with get_db() as db:
        rules = await fetch_distribution_rules(db, int(current_user["id"]))
    return {"rules": rules}


@app.put("/api/rules")
async def api_save_rules(payload: SaveRulesIn, current_user: dict = Depends(get_current_user)):
    total_pct = sum((to_money(r.percent) for r in payload.rules), Decimal("0"))
    if total_pct != Decimal("100"):
        raise HTTPException(status_code=400, detail=f"Сума відсотків має бути 100%, зараз: {total_pct}%")

    async with get_db() as db:
        await save_distribution_rules(
            db,
            int(current_user["id"]),
            [(r.envelope_id, r.percent) for r in payload.rules],
        )
    return {"status": "ok", "count": len(payload.rules)}


@app.post("/api/income/distribute")
async def api_distribute_income(payload: DistributeIncomeIn, current_user: dict = Depends(get_current_user)):
    try:
        async with get_db() as db:
            result = await apply_distribution_rules(
                db,
                int(current_user["id"]),
                payload.amount,
                note=payload.note,
                today=date.today(),
            )
        return {"status": "ok", "result": result}
    except LedgerError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/transfers")
async def api_transfer_funds(payload: TransferFundsIn, current_user: dict = Depends(get_current_user)):
    try:
        async with get_db() as db:
            result = await transfer_envelope_funds(
                db,
                int(current_user["id"]),
                payload.from_envelope_id,
                payload.to_envelope_id,
                payload.amount,
                note=payload.note,
                today=date.today(),
            )
        return {"status": "ok", "result": result}
    except LedgerError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/expenses/quick")
async def api_quick_expense(payload: QuickExpenseIn, current_user: dict = Depends(get_current_user)):
    try:
        async with get_db() as db:
            result = await quick_expense_entry(
                db,
                int(current_user["id"]),
                payload.text,
                envelope_id=payload.envelope_id,
                source=payload.source,
                today=date.today(),
            )
        return {"status": "ok", "result": result}
    except LedgerError as exc:
        raise HTTPException(status_code=400, detail=str(exc))


if __name__ == "__main__":
    uvicorn.run(
        "app:app",
        host=os.getenv("HOST", "0.0.0.0"),
        port=int(os.getenv("PORT", "8000")),
        reload=False,
    )

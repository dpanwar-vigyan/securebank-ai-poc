"""HTTP API for the customer portal, the operations console and Orkes HTTP tasks.

Public demo endpoints carry no login (personas instead); route throttles, the daily
case cap and the nightly reset contain abuse. /case-steps/* needs the back-office key.
"""

import os
import time

from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel

from casework import service, steps, store
from casework.config import CUSTOMERS, ENGINES

router = APIRouter()


def _err(e: service.CaseError):
    raise HTTPException(status_code=e.status, detail=str(e))


def _case_or_404(case_id: str) -> dict:
    c = store.get_case(case_id)
    if not c:
        raise HTTPException(status_code=404, detail="Case not found")
    return c


# ── customer portal ───────────────────────────────────────────────────────────
@router.get("/customers/{customer_id}/transactions")
def customer_transactions(customer_id: str):
    if customer_id not in CUSTOMERS:
        raise HTTPException(status_code=404, detail="Unknown customer")
    return {"customer": {"id": customer_id, **CUSTOMERS[customer_id]}, "transactions": store.transactions(customer_id)}


@router.get("/customers/{customer_id}/cases")
def customer_cases(customer_id: str):
    cases = [c for c in store.list_cases() if c["customer_id"] == customer_id]
    cases.sort(key=lambda c: -c["created_at"])
    return {"cases": [service.customer_view(c) for c in cases], "now": time.time()}


class LodgeRequest(BaseModel):
    type: str                         # dispute | complaint
    customer_id: str
    txn_id: str = ""
    reason: str = ""
    description: str = ""
    evidence: str = "email"           # consistent | inconsistent | email | none
    product: str = ""
    category: str = ""
    outcome: str = ""
    contact: str = "Email"


@router.post("/cases")
async def lodge(req: LodgeRequest):
    try:
        if req.type == "dispute":
            c = await service.lodge_dispute(req.customer_id, req.txn_id, req.reason, req.description,
                                            req.evidence if req.evidence else "email")
        elif req.type == "complaint":
            c = await service.lodge_complaint(req.customer_id, req.product, req.category, req.description,
                                              req.outcome, req.contact)
        else:
            raise service.CaseError("Unknown case type")
    except service.CaseError as e:
        _err(e)
    return {"id": c["id"], "stage": "new"}


@router.get("/cases/{case_id}/customer")
def case_for_customer(case_id: str):
    return service.customer_view(_case_or_404(case_id))


class EventRequest(BaseModel):
    kind: str                         # voucher | reply
    consistent: bool = True
    via: str = "email"
    text: str = ""


@router.post("/cases/{case_id}/events")
async def case_event(case_id: str, req: EventRequest):
    ev = {"kind": req.kind}
    if req.kind == "voucher":
        ev.update(consistent=req.consistent, via="email")
    else:
        ev.update(text=req.text)
    try:
        return await service.route_event(case_id, ev)
    except service.CaseError as e:
        _err(e)


# ── operations console ───────────────────────────────────────────────────────
@router.get("/work")
def work():
    return service.work_overview()


@router.get("/cases/{case_id}")
def case_detail(case_id: str):
    return service.view(_case_or_404(case_id), with_events=True)


class StaffRequest(BaseModel):
    who: str
    queue: str = ""
    task_id: str = ""
    action: str = ""
    note: str = ""
    case_id: str = ""


@router.post("/work/cases/{case_id}/claim")
def claim(case_id: str, req: StaffRequest):
    try:
        return service.claim(case_id, req.who)
    except service.CaseError as e:
        _err(e)


@router.post("/work/next")
def next_task(req: StaffRequest):
    try:
        return service.next_task(req.queue, req.who) or {"case_id": None}
    except service.CaseError as e:
        _err(e)


@router.post("/work/cases/{case_id}/complete")
async def complete(case_id: str, req: StaffRequest):
    try:
        return await service.complete(case_id, req.task_id, req.action, req.note, req.who)
    except service.CaseError as e:
        _err(e)


@router.post("/work/emails/{email_id}/link")
async def link_email(email_id: str, req: StaffRequest):
    try:
        return await service.link_email(email_id, req.case_id, req.who)
    except service.CaseError as e:
        _err(e)


class SettingsRequest(BaseModel):
    default_engine: str | None = None
    fast_time: bool | None = None
    autonomy: str | None = None


@router.post("/work/admin/settings")
def save_settings(req: SettingsRequest):
    fields = {}
    if req.default_engine is not None:
        if req.default_engine not in ENGINES:
            raise HTTPException(status_code=400, detail="Unknown engine")
        fields["default_engine"] = req.default_engine
    if req.fast_time is not None:
        fields["fast_time"] = req.fast_time
    if req.autonomy is not None:
        if req.autonomy not in ("manual", "assist", "express"):
            raise HTTPException(status_code=400, detail="Unknown autonomy level")
        fields["autonomy"] = req.autonomy
    return store.save_settings(**fields)


@router.post("/work/admin/simulate-email")
def simulate_email():
    return service.simulate_unmatched_email()


_last_reset = {"t": 0.0}


@router.post("/work/admin/reset")
async def reset():
    if time.time() - _last_reset["t"] < 60:
        raise HTTPException(status_code=429, detail="The demo was reset a moment ago — try again in a minute.")
    _last_reset["t"] = time.time()
    return await service.reset_demo()


# ── Orkes HTTP tasks ──────────────────────────────────────────────────────────
class StepRequest(BaseModel):
    args: dict = {}


@router.post("/case-steps/{step}")
def case_step(step: str, req: StepRequest, x_backoffice_key: str = Header(default="")):
    key = os.getenv("DEMO_API_KEY", "")
    if not key or x_backoffice_key != key:
        raise HTTPException(status_code=401, detail="Unauthorised")
    try:
        return steps.run(step, req.args)
    except KeyError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))

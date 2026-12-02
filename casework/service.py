"""Case service — lodging, the event router, the work queue and the demo reset.

The router and the work queue never change case state themselves: they record the
event, then hand it to the case's engine, whose workflow runs the steps that do.
"""

import secrets
import time

from casework import engines, rules, store
from casework.config import (COMPLAINT_RESOLVE_DAYS, CUSTOMERS, DAILY_CASE_CAP, DAY, DISPUTE_RESOLVE_DAYS,
                             ENGINES, FAST_DAY, QUEUES, REASONS, STAFF, VOUCHER_WAIT_DAYS, ACTIONS)


class CaseError(Exception):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


def _guard_daily_cap():
    if store.bump_daily_count() > DAILY_CASE_CAP:
        raise CaseError("The demo has reached today’s case limit — please try again tomorrow.", 429)


def _engine_for_new_case(override: str | None) -> str:
    name = override or store.settings()["default_engine"]
    if name not in ENGINES:
        raise CaseError(f"Unknown engine {name}")
    if name not in engines.available():
        raise CaseError(f"{name.title()} isn’t available on this stack yet", 409)
    return name


def _day_seconds() -> int:
    return FAST_DAY if store.settings().get("fast_time") else DAY


async def _start(case: dict) -> dict:
    store.put_case(case)
    store.add_event(case["id"], "created", f"{case['type'].title()} lodged in the customer portal", "customer",
                    at=case["created_at"])
    try:
        wid = await engines.get(case["engine"]).start(case)
    except Exception as e:
        store.update_case(case["id"], stage="declined", decision={"action": "error", "note": "Could not start the workflow", "by": "system"})
        store.add_event(case["id"], "error", f"Workflow failed to start: {type(e).__name__}")
        raise CaseError("Couldn’t start the case workflow — please try again.", 503) from e
    store.update_case(case["id"], workflow_id=wid)
    return {**case, "workflow_id": wid}


async def lodge_dispute(customer_id: str, txn_id: str, reason: str, description: str, evidence: str,
                        engine: str | None = None, created_days_ago: float = 0, guard: bool = True) -> dict:
    if customer_id not in CUSTOMERS:
        raise CaseError("Unknown customer")
    if reason not in REASONS:
        raise CaseError("Unknown reason")
    if evidence not in ("consistent", "inconsistent", "email", "none"):
        raise CaseError("Unknown evidence option")
    txn = store.get_transaction(customer_id, txn_id)
    if not txn:
        raise CaseError("Unknown transaction")
    if guard:
        _guard_daily_cap()
    day = _day_seconds()
    created = time.time() - created_days_ago * day
    case = {
        "id": store.next_id("DSP"), "type": "dispute", "customer_id": customer_id,
        "engine": _engine_for_new_case(engine), "stage": "new", "day_seconds": day,
        "created_at": created, "due_at": created + DISPUTE_RESOLVE_DAYS * day,
        "reason": reason, "description": description[:1000], "evidence": evidence, "txn": txn,
    }
    if REASONS[reason]["needs_voucher"] and evidence == "email":
        case["timer_at"] = created + VOUCHER_WAIT_DAYS * day
    return await _start(case)


async def lodge_complaint(customer_id: str, product: str, category: str, description: str, outcome: str,
                          contact: str, engine: str | None = None, created_days_ago: float = 0,
                          guard: bool = True) -> dict:
    if customer_id not in CUSTOMERS:
        raise CaseError("Unknown customer")
    if not description.strip():
        raise CaseError("Please tell us what happened")
    if guard:
        _guard_daily_cap()
    day = _day_seconds()
    created = time.time() - created_days_ago * day
    case = {
        "id": store.next_id("CMP"), "type": "complaint", "customer_id": customer_id,
        "engine": _engine_for_new_case(engine), "stage": "new", "day_seconds": day,
        "created_at": created, "due_at": created + COMPLAINT_RESOLVE_DAYS * day,
        "product": product[:60], "category": category[:60], "description": description[:2000],
        "outcome": outcome[:300], "contact": contact[:40],
        "triage": rules.triage_rules(category, description, outcome),
    }
    return await _start(case)


# ── event router ──────────────────────────────────────────────────────────────
async def route_event(case_id: str, event: dict, actor: str = "customer", note: str = "") -> dict:
    case = store.get_case(case_id)
    if not case:
        raise CaseError("Case not found", 404)
    if case["stage"] in ("resolved", "declined", "new"):
        raise CaseError("This case isn’t accepting updates right now", 409)
    kind = event.get("kind")
    if kind == "voucher":
        text = note or ("Email received at " + reply_address(case_id) if event.get("via") == "email" else "Voucher received")
        store.add_event(case_id, "email" if event.get("via") in ("email", "triage") else "voucher", text, actor, event)
    elif kind == "reply":
        event["text"] = str(event.get("text", ""))[:1000]
        store.add_event(case_id, "reply", "Customer replied: " + event["text"], actor, event)
    else:
        raise CaseError("Unknown event")
    try:
        delivered = await engines.get(case["engine"]).send_event(case, event)
    except engines.EngineError as e:
        raise CaseError(str(e), 409) from e
    store.add_event(case_id, "engine", delivered)
    return {"status": "delivered", "engine": case["engine"]}


def reply_address(case_id: str) -> str:
    return f"case+{case_id}@disputes.askmybank.ai"


# ── work queue ────────────────────────────────────────────────────────────────
def _staff(who: str) -> dict:
    if who not in STAFF:
        raise CaseError("Unknown staff member", 403)
    return STAFF[who]


def claim(case_id: str, who: str) -> dict:
    _staff(who)
    case = store.get_case(case_id)
    if not case or not case.get("open_task"):
        raise CaseError("No open task on this case", 409)
    if case.get("assignee") and case["assignee"] != who:
        raise CaseError(f"Already assigned to {case['assignee']}", 409)
    store.update_task(case_id, case["open_task"], assignee=who)
    store.update_case(case_id, assignee=who)
    store.add_event(case_id, "assign", f"Claimed by {who}", who)
    return {"status": "claimed"}


def next_task(queue: str, who: str) -> dict | None:
    _staff(who)
    open_ = [c for c in store.list_cases() if c["stage"] == queue and c.get("open_task") and not c.get("assignee")]
    open_.sort(key=lambda c: (not (c.get("triage") or {}).get("vulnerable"), c["due_at"]))
    for c in open_:
        try:
            claim(c["id"], who)
            return {"case_id": c["id"]}
        except CaseError:
            continue
    return None


async def complete(case_id: str, task_id: str, action: str, note: str, who: str) -> dict:
    staff = _staff(who)
    case = store.get_case(case_id)
    if not case or case.get("open_task") != task_id:
        raise CaseError("That task is no longer open — refresh the case", 409)
    queue = case["stage"]
    if action not in ACTIONS.get(queue, ()):
        raise CaseError("That action isn’t allowed in this queue")
    if queue == "approvals" and staff["role"] != "lead":
        raise CaseError("Only a team lead can approve", 403)
    if queue != "approvals" and case.get("assignee") != who:
        raise CaseError("Claim the case before acting on it", 409)
    if action == "request_info" and not note.strip():
        raise CaseError("Say what you need from the customer")
    try:
        await engines.get(case["engine"]).decide(case, task_id, {"action": action, "note": note[:1000], "by": who})
    except engines.EngineError as e:
        raise CaseError(str(e), 409) from e
    return {"status": "accepted"}


async def link_email(email_id: str, case_id: str, who: str) -> dict:
    _staff(who)
    if not store.get_email(email_id):
        raise CaseError("Email not found", 404)
    r = await route_event(case_id, {"kind": "voucher", "consistent": True, "via": "triage"}, who,
                          note="Unmatched email linked to this case by operations")
    store.delete_email(email_id)
    return r


def simulate_unmatched_email() -> dict:
    e = {"id": "EML-" + secrets.token_hex(3).upper(), "received_at": time.time(), "from": "customer@example.com",
         "to": "disputes@disputes.askmybank.ai", "subject": "Here is my receipt", "attachment": "receipt.pdf",
         "note": "No case number in the address or subject"}
    store.put_email(e)
    return e


# ── read models for the screens ───────────────────────────────────────────────
def view(case: dict, with_events: bool = False) -> dict:
    v = {k: case.get(k) for k in ("id", "type", "customer_id", "engine", "stage", "waiting_for", "assignee",
                                  "created_at", "due_at", "day_seconds", "timer_at", "reason", "description", "txn",
                                  "voucher", "compare", "triage", "product", "category", "outcome", "contact",
                                  "decision", "open_task", "version", "overdue", "workflow_id")}
    v["customer_name"] = CUSTOMERS.get(case["customer_id"], {}).get("name", case["customer_id"])
    v["card"] = CUSTOMERS.get(case["customer_id"], {}).get("card", "")
    v["reply_address"] = reply_address(case["id"]) if case["type"] == "dispute" else None
    try:
        v["engine_link"] = engines.ENGINES[case["engine"]].link(case)
    except Exception:
        v["engine_link"] = ""
    if with_events:
        v["events"] = store.events(case["id"])
    return v


def customer_view(case: dict) -> dict:
    """What a customer may see — no internal engine or staff detail."""
    shown = ("created", "voucher", "email", "reply", "notify")
    v = view(case)
    for k in ("engine", "engine_link", "workflow_id", "assignee", "open_task", "triage", "compare"):
        v.pop(k, None)
    v["events"] = [{"t": e["t"], "kind": e["kind"], "text": e["text"]} for e in store.events(case["id"]) if e["kind"] in shown]
    return v


def work_overview() -> dict:
    cases = [view(c) for c in store.list_cases()]
    return {"cases": cases, "emails": store.list_emails(), "settings": store.settings(),
            "engines": engines.available(), "queues": list(QUEUES), "now": time.time()}


# ── demo reset ────────────────────────────────────────────────────────────────
def seed_transactions():
    t = time.time()
    d = lambda n: t - n * DAY
    alex = [
        ("TXN-88213", 1, "StreamBox Plus", 22.99, "Subscription"), ("TXN-88212", 1, "StreamBox Plus", 22.99, "Subscription"),
        ("TXN-88207", 3, "Harbour Electronics", 649.00, "Shopping"), ("TXN-88199", 4, "Cafe Lune", 48.50, "Dining"),
        ("TXN-88188", 6, "QuickParcel Online", 189.95, "Shopping"), ("TXN-88175", 8, "Urban Fitness", 64.00, "Subscription"),
        ("TXN-88160", 9, "Metro Fuel", 91.37, "Transport"), ("TXN-88141", 12, "Coastal Hotels", 412.00, "Travel"),
        ("TXN-88120", 14, "NXP*DIGI SVCS LTD", 129.00, "Other"), ("TXN-88102", 16, "Northside Grocers", 156.20, "Groceries"),
    ]
    others = {
        "CUS-1002": [("TXN-77310", 9, "FixIt Phone Repairs", 310.00, "Services"), ("TXN-77101", 11, "Coastal Hotels", 412.00, "Travel")],
        "CUS-1003": [("TXN-77402", 3, "GLX*GAMESTORE", 89.99, "Entertainment")],
        "CUS-1004": [("TXN-76990", 30, "Loft Living Furniture", 1240.00, "Shopping")],
        "CUS-1005": [("TXN-77380", 5, "Urban Fitness", 64.00, "Subscription")],
    }
    mk = lambda rows: [{"id": i, "date": d(n), "merchant": m, "amount": a, "category": c} for i, n, m, a, c in rows]
    store.put_transactions("CUS-1001", mk(alex))
    for cid, rows in others.items():
        store.put_transactions(cid, mk(rows))


async def reset_demo() -> dict:
    terminated = 0
    for name in engines.available():
        try:
            terminated += await engines.ENGINES[name].terminate_all()
        except Exception as e:
            print(f"[cases] terminate {name} failed: {e}")
    removed = store.wipe()
    store.save_settings(fast_time=False, autonomy="express")
    seed_transactions()
    eng = engines.available()
    pick = lambda i: eng[i % len(eng)]
    seeds = [
        lambda: lodge_dispute("CUS-1002", "TXN-77310", "wrong_amount", "Quoted $180 for the repair, charged $310.", "inconsistent", pick(0), 6, False),
        lambda: lodge_dispute("CUS-1003", "TXN-77402", "not_recognised", "Never shopped here. Card was in my wallet.", "none", pick(1), 2, False),
        lambda: lodge_dispute("CUS-1004", "TXN-76990", "goods_not_received", "Sofa was due 3 weeks ago, merchant not answering.", "consistent", pick(0), 12, False),
        lambda: lodge_dispute("CUS-1005", "TXN-77380", "subscription", "Cancelled in March, still being charged.", "email", pick(1), 4, False),
        lambda: lodge_dispute("CUS-1002", "TXN-77101", "charged_twice", "Hotel charged the deposit twice.", "consistent", pick(0), 9, False),
        lambda: lodge_complaint("CUS-1003", "Home loan", "Fees and charges", "Charged a break fee nobody told me about when I refinanced.", "Refund the fee", "Email", pick(1), 3, False),
        lambda: lodge_complaint("CUS-1004", "Credit card", "Financial difficulty", "I lost my job and asked for a payment pause, but the late fees keep coming.", "Pause repayments and waive fees", "Phone", pick(0), 1, False),
    ]
    created = []
    for s in seeds:
        try:
            created.append((await s())["id"])
        except CaseError as e:
            print(f"[cases] seed failed: {e}")
    em = simulate_unmatched_email()
    store.put_email({**em, "from": "p.nair@example.com", "subject": "Receipt for my hotel dispute", "attachment": "folio_scan.jpg"})
    return {"terminated": terminated, "removed": removed, "seeded": created}

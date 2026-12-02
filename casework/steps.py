"""Workflow steps — the only code that changes a case's state.

Both engines call these: Temporal through the worker (direct Lambda invoke,
{"source": "case_step"}), Orkes through HTTP tasks (POST /case-steps/{step}).
Each step returns what the engine should do next:

  {"next": "wait", "waiting_for": "voucher" | "info", "timeout_s": 600}
  {"next": "task", "queue": "disputes", "assignee": None}
  {"next": "continue"}     keep waiting on the open task (event didn't change the route)
  {"next": "close"}
"""

import time

from casework import rules, store
from casework.config import ACTIONS, INFO_WAIT_DAYS, REASONS

ENGINE_LABEL = {"temporal": "Temporal", "orkes": "Orkes"}


def _log(cid, kind, text, actor="system", payload=None):
    store.add_event(cid, kind, text, actor, payload)


def _close(case: dict, outcome: str, note: str, by: str = "workflow") -> dict:
    store.update_case(case["id"], stage=outcome, decision={"action": outcome, "note": note, "by": by},
                      waiting_for=None, open_task=None, timer_at=None)
    _log(case["id"], "notify", "Outcome sent to customer")
    return {"next": "close"}


def _autonomy() -> str:
    return store.settings().get("autonomy", "express")


def _process_voucher(case: dict, voucher: dict, via: str) -> dict:
    cid = case["id"]
    mode = _autonomy()
    _log(cid, "voucher", f"Voucher ({voucher['doc_type'].lower()}) added to the case via {via}")
    if mode == "manual":
        # Kill switch: no automated evidence check. The workflow keeps running; people take over.
        store.update_case(cid, voucher=voucher, compare=None, waiting_for=None, timer_at=None)
        _log(cid, "route", "Kill switch on — automated evidence check paused → Disputes – investigation (manual review)")
        return {"next": "task", "queue": "disputes"}

    cmp = rules.compare(case["reason"], case["txn"], voucher)
    store.update_case(cid, voucher=voucher, compare=cmp, waiting_for=None, timer_at=None)
    _log(cid, "ai", "Fields extracted: merchant, date, amount"
         + (", delivery" if case["reason"] == "goods_not_received" else "")
         + (", cancellation date" if case["reason"] == "subscription" else "")
         + " (simulated — Box AI Extract in phase 4)")
    case = {**case, "voucher": voucher}
    route = rules.route_after_voucher(case, cmp)
    amt = case["txn"]["amount"]
    verdict = "supports the claim" if cmp["supports"] else f"doesn’t support the claim ({cmp['why'].lower()})"
    if mode == "assist":
        queue = "chargeback" if route == "chargeback" else "disputes"
        _log(cid, "route", f"Assist mode — recommendation only: evidence {verdict}. A person decides → {queue}")
        return {"next": "task", "queue": queue}
    if route == "auto_refund":
        refund = rules.refund_amount(case)
        _log(cid, "route", f"Evidence supports the claim, {rules.money(amt)} ≤ ${rules.AUTO_REFUND_LIMIT:.0f} → auto-resolved, refund {rules.money(refund)}")
        return _close(case, "resolved", f"{cmp['why']}. Refund {rules.money(refund)}")
    if route == "chargeback":
        _log(cid, "route", "Evidence supports the claim → Chargeback")
        return {"next": "task", "queue": "chargeback"}
    if cmp["supports"]:
        _log(cid, "route", f"Evidence supports the claim, above ${rules.AUTO_REFUND_LIMIT:.0f} → Disputes – investigation")
    else:
        _log(cid, "route", f"Evidence {verdict} → Disputes – investigation")
    return {"next": "task", "queue": "disputes"}


def _wait_voucher(case: dict) -> dict:
    return {"next": "wait", "waiting_for": "voucher", "timeout_s": max(1, case["timer_at"] - time.time())}


# ── steps ─────────────────────────────────────────────────────────────────────
def case_open(case_id: str, engine_ref: dict) -> dict:
    case = store.require_case(case_id)
    if case["stage"] != "new":          # retried step — don't redo the intake
        return _resume(case)
    eng = ENGINE_LABEL.get(engine_ref.get("engine"), "Engine")
    store.update_case(case_id, engine_ref=engine_ref)
    _log(case_id, "engine", f"{eng} workflow started ({engine_ref.get('workflow_id', '')})")
    _log(case_id, "notify", "Acknowledgement sent to customer")

    if case["type"] == "complaint":
        if _autonomy() == "manual":
            t = {**case["triage"], "method": "rules"}
            _log(case_id, "ai", f"Kill switch on — AI triage paused; keyword screen only: {t['severity']}"
                 + (" · possible vulnerability — prioritised" if t["vulnerable"] else ""))
        else:
            t = rules.triage_llm(case["category"], case["description"], case.get("outcome", ""))
            who = "AI triage (Nova Lite)" if t["method"] == "nova-lite" else "AI unavailable — keyword rules used"
            _log(case_id, "ai", f"{who}: {t['severity']}"
                 + (" · possible vulnerability — prioritised" if t["vulnerable"] else " · no vulnerability indicators")
                 + (f" — {t['reason']}" if t.get("reason") else ""))
        store.update_case(case_id, triage=t)
        return {"next": "task", "queue": "complaints"}

    if not REASONS[case["reason"]]["needs_voucher"]:
        _log(case_id, "route", "Unauthorised — no voucher needed → Disputes – investigation")
        return {"next": "task", "queue": "disputes"}
    ev = case.get("evidence")
    if ev in ("consistent", "inconsistent"):
        v = rules.sample_voucher(case["reason"], case["txn"], ev == "consistent")
        return _process_voucher(case, v, "upload (demo receipt)")
    store.update_case(case_id, stage="waiting", waiting_for="voucher")
    days = round((case["timer_at"] - time.time()) / case["day_seconds"], 1)
    _log(case_id, "timer", f"Waiting for the voucher by email (up to {days:g} days)")
    return _wait_voucher(case)


def _resume(case: dict) -> dict:
    if case["stage"] == "waiting":
        if case.get("waiting_for") == "voucher":
            return _wait_voucher(case)
        return {"next": "wait", "waiting_for": "info", "timeout_s": INFO_WAIT_DAYS * case["day_seconds"]}
    if case["stage"] in ("resolved", "declined"):
        return {"next": "close"}
    return {"next": "task", "queue": case["stage"], "assignee": case.get("assignee")}


def customer_event(case_id: str, event: dict, open_task: str | None = None) -> dict:
    case = store.require_case(case_id)
    kind = event.get("kind")
    if case["stage"] in ("resolved", "declined"):
        _log(case_id, "note", f"Late {kind} received after the case closed — kept for the record")
        return {"next": "close"}

    if kind == "voucher":
        if case.get("voucher"):
            _log(case_id, "note", "Another voucher received — kept for the record")
            return {"next": "continue"} if open_task else _resume(case)
        if open_task:
            store.update_task(case_id, open_task, status="cancelled", closed_at=time.time())
            _log(case_id, "task", f"Open task {open_task} cancelled — new evidence arrived")
        v = rules.sample_voucher(case["reason"], case["txn"], bool(event.get("consistent", True)))
        return _process_voucher(case, v, event.get("via", "email"))

    if kind == "reply":
        if case["stage"] != "waiting":
            _log(case_id, "note", "Customer message received")
            return {"next": "continue"} if open_task else _resume(case)
        back = case.get("return_to") or ("complaints" if case["type"] == "complaint" else "disputes")
        store.update_case(case_id, waiting_for=None, return_to=None)
        _log(case_id, "route", f"Customer replied → back to {back}")
        return {"next": "task", "queue": back, "assignee": case.get("decision", {}).get("by")}

    _log(case_id, "note", f"Unknown event {kind} ignored")
    return {"next": "continue"} if open_task else _resume(case)


def wait_lapsed(case_id: str, waiting_for: str) -> dict:
    case = store.require_case(case_id)
    if case["stage"] != "waiting":
        return _resume(case)
    store.update_case(case_id, waiting_for=None, timer_at=None)
    if waiting_for == "voucher":
        _log(case_id, "timer", "Voucher wait lapsed → Disputes – investigation")
        return {"next": "task", "queue": "disputes"}
    back = case.get("return_to") or ("complaints" if case["type"] == "complaint" else "disputes")
    store.update_case(case_id, return_to=None)
    _log(case_id, "timer", f"No reply from the customer → back to {back}")
    return {"next": "task", "queue": back, "assignee": case.get("decision", {}).get("by")}


def create_task(case_id: str, queue: str, engine_ref: dict, task_id: str | None = None,
                assignee: str | None = None, iteration: int | None = None) -> dict:
    # Temporal passes its own task id; Orkes passes the loop iteration (or an existing id to re-wait)
    task_id = task_id or (f"T{iteration}" if iteration not in (None, "") else f"T{int(time.time() * 1000) % 10**7}")
    created = store.put_task(case_id, {"task_id": task_id, "queue": queue, "status": "open",
                                       "created_at": time.time(), "engine_ref": engine_ref})
    store.update_case(case_id, stage=queue, open_task=task_id, assignee=assignee or None)
    if created:
        _log(case_id, "task", f"Task {task_id} created in {queue}" + (f" for {assignee}" if assignee else ""))
    return {"task_id": task_id}


def apply_decision(case_id: str, task_id: str, decision: dict) -> dict:
    case = store.require_case(case_id)
    task = store.get_task(case_id, task_id) or {}
    if task.get("status") == "completed":            # retried step
        return _resume(case)
    action, note, who = decision["action"], decision.get("note", ""), decision.get("by", "staff")
    queue = case["stage"]
    store.update_task(case_id, task_id, status="completed", closed_at=time.time(), decision=decision)
    store.update_case(case_id, open_task=None)
    amt = rules.money(rules.refund_amount(case)) if case.get("txn") else ""
    quote = f" — “{note}”" if note else ""

    if action in ("refund", "chargeback_won"):
        text = f"Refund approved: {amt}" if action == "refund" else f"Chargeback won — customer refunded {amt}"
        _log(case_id, "decision", text + quote, who)
        return _close(case, "resolved", note or text, who)
    if action in ("decline", "chargeback_lost"):
        text = "Dispute declined" if action == "decline" else "Chargeback lost — dispute declined"
        _log(case_id, "decision", text + quote, who)
        return _close(case, "declined", note or text, who)
    if action == "request_info":
        _log(case_id, "decision", "More information requested from the customer" + quote, who)
        store.update_case(case_id, stage="waiting", waiting_for="info", return_to=queue,
                          decision={"action": action, "note": note, "by": who})
        return {"next": "wait", "waiting_for": "info", "timeout_s": INFO_WAIT_DAYS * case["day_seconds"]}
    if action == "chargeback":
        _log(case_id, "decision", "Chargeback raised with the card scheme" + quote, who)
        return {"next": "task", "queue": "chargeback", "assignee": who}
    if action in ("escalate", "send_for_approval"):
        text = "Escalated to team lead for approval" if action == "escalate" else "Response drafted and sent for approval"
        _log(case_id, "decision", text + quote, who)
        store.update_case(case_id, return_to=queue, decision={"action": action, "note": note, "by": who})
        return {"next": "task", "queue": "approvals"}
    if action == "approve":
        proposal = case.get("decision") or {}
        if case["type"] == "complaint":
            _log(case_id, "decision", "Response approved and sent to the customer" + quote, who)
            return _close(case, "resolved", proposal.get("note") or "Final response sent", who)
        _log(case_id, "decision", f"Approved: refund {amt}" + quote, who)
        return _close(case, "resolved", proposal.get("note") or f"Refund {amt}", who)
    if action == "send_back":
        back = case.get("return_to") or ("complaints" if case["type"] == "complaint" else "disputes")
        proposer = (case.get("decision") or {}).get("by")
        _log(case_id, "decision", "Sent back to the investigator" + quote, who)
        store.update_case(case_id, return_to=None)
        return {"next": "task", "queue": back, "assignee": proposer}
    raise ValueError(f"Unknown action {action}")


def deadline_breached(case_id: str) -> dict:
    case = store.require_case(case_id)
    if case["stage"] not in ("resolved", "declined"):
        store.update_case(case_id, overdue=True)
        _log(case_id, "timer", "Resolution deadline passed — flagged overdue for the team lead")
    return {}


# ── Orkes shapes ──────────────────────────────────────────────────────────────
# Orkes flows branch on {"next": …} with a SWITCH and wait with WAIT tasks, so these
# wrappers add what the flow needs (a duration string, stable keys) and drain events
# that arrived while the flow was between steps.
def _orkes_shape(case_id: str, r: dict) -> dict:
    while r["next"] == "wait":
        case = store.require_case(case_id)
        pending = case.get("pending_events") or []
        if not pending:
            break
        store.update_case(case_id, pending_events=pending[1:] or None)
        _log(case_id, "engine", "Parked event picked up before the Orkes wait step")
        r = customer_event(case_id, pending[0])
    if r["next"] == "wait":
        r["wait_duration"] = f"{max(1, int(r['timeout_s']))} seconds"
    if r["next"] == "task":
        r["task_id"] = r.get("task_id") or ""
        r["assignee"] = r.get("assignee") or ""
    return r


def orkes_open(case_id: str, workflow_id: str) -> dict:
    return _orkes_shape(case_id, case_open(case_id, {"engine": "orkes", "workflow_id": workflow_id}))


def orkes_after_wait(case_id: str, waiting_for: str, event: dict | None = None) -> dict:
    r = customer_event(case_id, event) if event else wait_lapsed(case_id, waiting_for)
    return _orkes_shape(case_id, r)


def orkes_after_task(case_id: str, task_id: str, decision: dict | None = None, event: dict | None = None) -> dict:
    if decision:
        r = apply_decision(case_id, task_id, {k: decision.get(k, "") for k in ("action", "note", "by")})
    elif event:
        r = customer_event(case_id, event, open_task=task_id)
        if r["next"] == "continue":
            case = store.require_case(case_id)
            r = {"next": "task", "queue": case["stage"], "assignee": case.get("assignee"), "task_id": task_id}
    else:
        r = _resume(store.require_case(case_id))
    return _orkes_shape(case_id, r)


STEPS = {
    "orkes_open": orkes_open,
    "orkes_after_wait": orkes_after_wait,
    "orkes_after_task": orkes_after_task,
    "case_open": case_open,
    "customer_event": customer_event,
    "wait_lapsed": wait_lapsed,
    "create_task": create_task,
    "apply_decision": apply_decision,
    "deadline_breached": deadline_breached,
}


def run(step: str, args: dict) -> dict:
    if step not in STEPS:
        raise ValueError(f"Unknown case step {step}")
    return STEPS[step](**args)


def allowed_actions(queue: str) -> tuple:
    return ACTIONS.get(queue, ())

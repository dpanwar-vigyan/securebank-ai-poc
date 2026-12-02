"""Orkes Conductor adapter for case workflows.

Orkes calls the shared steps over HTTP (POST /case-steps/{step}); this module is the
other direction — the Lambda starting workflows and completing their WAIT tasks.

Events and decisions are delivered by completing the workflow's in-progress WAIT task.
If the flow isn't at a WAIT yet (it's between HTTP steps), the event is parked on the
case (pending_events) and the next step picks it up before waiting — Temporal buffers
signals for us; with Orkes we do it ourselves.
"""

import os
import time

import requests

from casework import store
from casework.config import ORKES_CASE_WORKFLOW

API = os.getenv("ORKES_API_URL", "https://developer.orkescloud.com/api").rstrip("/")
_token = {"value": "", "exp": 0.0}


class OrkesError(Exception):
    pass


def _auth() -> dict:
    if time.time() > _token["exp"]:
        r = requests.post(f"{API}/token", json={"keyId": os.getenv("ORKES_KEY_ID", ""),
                                                "keySecret": os.getenv("ORKES_KEY_SECRET", "")}, timeout=10)
        r.raise_for_status()
        _token["value"] = r.json().get("token", "")
        _token["exp"] = time.time() + 3000
    return {"X-Authorization": _token["value"], "Content-Type": "application/json"}


def _req(method: str, path: str, **kw):
    r = requests.request(method, API + path, headers=_auth(), timeout=15, **kw)
    if r.status_code >= 400:
        raise OrkesError(f"Orkes {method} {path} → {r.status_code}: {r.text[:200]}")
    return r


def start(case: dict) -> str:
    body = {
        "name": ORKES_CASE_WORKFLOW,
        "correlationId": case["id"],
        "input": {"case_id": case["id"], "api_base_url": os.getenv("CASES_API_BASE", ""),
                  "backoffice_key": os.getenv("DEMO_API_KEY", "")},
    }
    return _req("POST", "/workflow", json=body).text.strip().strip('"')


def _waiting_task(workflow_id: str, prefix: str | None = None) -> dict | None:
    wf = _req("GET", f"/workflow/{workflow_id}", params={"includeTasks": "true"}).json()
    if wf.get("status") != "RUNNING":
        return None
    for t in reversed(wf.get("tasks", [])):
        if t.get("taskType") == "WAIT" and t.get("status") == "IN_PROGRESS":
            if prefix is None or t.get("referenceTaskName", "").startswith(prefix):
                return t
    return None


def _complete(workflow_id: str, task: dict, output: dict) -> None:
    _req("POST", "/tasks", json={"workflowInstanceId": workflow_id, "taskId": task["taskId"],
                                 "status": "COMPLETED", "outputData": output})


def send_event(case: dict, event: dict) -> str:
    wid = case.get("workflow_id")
    if not wid:
        raise OrkesError("Case has no Orkes workflow")
    for _ in range(3):
        t = _waiting_task(wid)
        if t:
            _complete(wid, t, {"event": event})
            return f"Completed waiting task {t['referenceTaskName']} in the Orkes workflow"
        time.sleep(1)
    fresh = store.get_case(case["id"]) or case
    store.update_case(case["id"], pending_events=(fresh.get("pending_events") or []) + [event])
    return "Orkes flow is between steps — event parked on the case; it is picked up before the next wait"


def decide(case: dict, task_id: str, decision: dict) -> dict:
    from casework.engines import EngineError
    wid = case.get("workflow_id")
    t = _waiting_task(wid, "wait_decision") if wid else None
    if not t:
        raise EngineError("The Orkes workflow isn’t waiting for a decision — refresh the case")
    _complete(wid, t, {"decision": {"task_id": task_id, **decision}})
    return {"accepted": True, "task_id": task_id}


def terminate_all() -> int:
    q = f"workflowType IN ({ORKES_CASE_WORKFLOW}) AND status IN (RUNNING)"
    r = _req("GET", "/workflow/search", params={"start": 0, "size": 200, "query": q}).json()
    n = 0
    for wf in r.get("results", []):
        try:
            _req("DELETE", f"/workflow/{wf['workflowId']}", params={"reason": "demo reset"})
            n += 1
        except OrkesError:
            pass
    return n

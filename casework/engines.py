"""Engine adapters — the only place that knows which orchestrator a case runs on.

Each adapter implements:
  start(case)                     start the case workflow
  send_event(case, event)         deliver a customer / email event to the running workflow
  decide(case, task_id, decision) hand a staff decision to the workflow; returns once accepted
"""

import os
import time

from casework.config import ORKES_CASE_WORKFLOW, TEMPORAL_CASE_QUEUE, TEMPORAL_CASE_WORKFLOW


class EngineError(Exception):
    pass


def workflow_id(case_id: str) -> str:
    return f"case-{case_id}"


class TemporalEngine:
    name = "temporal"

    _cached = (None, None)   # (event loop, client) — a connection is bound to its loop

    async def _client(self):
        import asyncio
        from workflows.temporal.config import get_client
        loop = asyncio.get_running_loop()
        if self._cached[0] is not loop:
            TemporalEngine._cached = (loop, await get_client())
        return self._cached[1]

    async def start(self, case: dict) -> str:
        client = await self._client()
        wid = workflow_id(case["id"])
        await client.start_workflow(
            TEMPORAL_CASE_WORKFLOW,
            {"case_id": case["id"], "deadline_s": max(1, case["due_at"] - time.time())},
            id=wid, task_queue=TEMPORAL_CASE_QUEUE,
        )
        return wid

    async def send_event(self, case: dict, event: dict) -> str:
        client = await self._client()
        await client.get_workflow_handle(workflow_id(case["id"])).signal("case_event", event)
        return "Signal case_event sent to the Temporal workflow"

    async def decide(self, case: dict, task_id: str, decision: dict) -> dict:
        from temporalio.client import WorkflowUpdateFailedError
        client = await self._client()
        try:
            return await client.get_workflow_handle(workflow_id(case["id"])).execute_update(
                "decide", {"task_id": task_id, **decision})
        except WorkflowUpdateFailedError as e:
            raise EngineError(f"Workflow rejected the decision: {e.cause or e}") from e

    async def terminate_all(self) -> int:
        client = await self._client()
        n = 0
        async for wf in client.list_workflows(
                f"WorkflowType = '{TEMPORAL_CASE_WORKFLOW}' AND ExecutionStatus = 'Running'"):
            try:
                await client.get_workflow_handle(wf.id, run_id=wf.run_id).terminate("demo reset")
                n += 1
            except Exception:
                pass
        return n

    def link(self, case: dict) -> str:
        ns = os.getenv("TEMPORAL_NAMESPACE", "")
        return f"https://cloud.temporal.io/namespaces/{ns}/workflows/{workflow_id(case['id'])}" if ns else ""


class OrkesEngine:
    name = "orkes"

    def available(self) -> bool:
        return bool(os.getenv("ORKES_KEY_ID") and os.getenv("ORKES_KEY_SECRET"))

    async def start(self, case: dict) -> str:
        from casework import orkes
        return orkes.start(case)

    async def send_event(self, case: dict, event: dict) -> str:
        from casework import orkes
        return orkes.send_event(case, event)

    async def decide(self, case: dict, task_id: str, decision: dict) -> dict:
        from casework import orkes
        return orkes.decide(case, task_id, decision)

    async def terminate_all(self) -> int:
        from casework import orkes
        return orkes.terminate_all()

    def link(self, case: dict) -> str:
        wf = (case.get("engine_ref") or {}).get("workflow_id", "")
        return f"https://developer.orkescloud.com/execution/{wf}" if wf else ""


ENGINES = {"temporal": TemporalEngine(), "orkes": OrkesEngine()}


def get(name: str):
    if name not in ENGINES:
        raise EngineError(f"Unknown engine {name}")
    if name == "orkes" and not ENGINES["orkes"].available():
        raise EngineError("Orkes is not configured on this stack yet")
    return ENGINES[name]


def available() -> list[str]:
    return ["temporal"] + (["orkes"] if ENGINES["orkes"].available() else [])

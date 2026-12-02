"""
One workflow per case. The steps (Lambda) hold the business logic and tell the
workflow what to do next; the workflow owns waiting, timers and staff decisions.

  case_open ─┬─ wait (voucher / customer info) ── signal case_event ──▶ customer_event
             │        └─ timer lapses ─────────────────────────────▶ wait_lapsed
             ├─ task (queue) ── Update "decide" ──▶ apply_decision ──▶ next …
             └─ close
  in parallel: resolution deadline timer ──▶ deadline_breached
"""

import asyncio
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from workflows.temporal.cases import WORKFLOW_NAME

RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=2),
    backoff_coefficient=2.0,
    maximum_interval=timedelta(minutes=1),
    maximum_attempts=6,
    non_retryable_error_types=["KeyError", "ValueError", "TypeError"],
)


@workflow.defn(name=WORKFLOW_NAME)
class CaseWorkflow:
    def __init__(self):
        self._events: list[dict] = []
        self._decision: dict | None = None
        self._task_id: str | None = None
        self._stage = "opening"
        self._closed = False
        self._tasks = 0

    # ── inbound ──────────────────────────────────────────────────────────────
    @workflow.signal(name="case_event")
    def case_event(self, event: dict) -> None:
        self._events.append(event)

    @workflow.update(name="decide")
    def decide(self, decision: dict) -> dict:
        self._decision = decision
        return {"accepted": True, "task_id": decision["task_id"]}

    @decide.validator
    def _validate_decision(self, decision: dict) -> None:
        if self._closed or not self._task_id or decision.get("task_id") != self._task_id or self._decision is not None:
            raise ValueError("No matching open task — the case has moved on")

    @workflow.query(name="stage")
    def stage(self) -> dict:
        return {"stage": self._stage, "task_id": self._task_id, "closed": self._closed}

    # ── helpers ──────────────────────────────────────────────────────────────
    async def _step(self, name: str, args: dict) -> dict:
        return await workflow.execute_activity(name, args, start_to_close_timeout=timedelta(minutes=2),
                                               retry_policy=RETRY)

    async def _deadline(self, case_id: str, seconds: float) -> None:
        try:
            await workflow.wait_condition(lambda: self._closed, timeout=timedelta(seconds=max(1, seconds)))
        except asyncio.TimeoutError:
            if not self._closed:
                await self._step("deadline_breached", {"case_id": case_id})

    # ── run ──────────────────────────────────────────────────────────────────
    @workflow.run
    async def run(self, inp: dict) -> dict:
        cid = inp["case_id"]
        info = workflow.info()
        ref = {"engine": "temporal", "workflow_id": info.workflow_id, "run_id": info.run_id}
        deadline = asyncio.create_task(self._deadline(cid, inp.get("deadline_s", 0)))

        nxt = await self._step("case_open", {"case_id": cid, "engine_ref": ref})
        while nxt["next"] != "close":
            if nxt["next"] == "wait":
                self._stage = f"waiting for {nxt['waiting_for']}"
                try:
                    await workflow.wait_condition(lambda: bool(self._events),
                                                  timeout=timedelta(seconds=max(1, nxt["timeout_s"])))
                    nxt = await self._step("customer_event", {"case_id": cid, "event": self._events.pop(0)})
                except asyncio.TimeoutError:
                    nxt = await self._step("wait_lapsed", {"case_id": cid, "waiting_for": nxt["waiting_for"]})

            elif nxt["next"] == "task":
                self._tasks += 1
                task_id = f"T{self._tasks}"
                await self._step("create_task", {"case_id": cid, "task_id": task_id, "queue": nxt["queue"],
                                                 "assignee": nxt.get("assignee"), "engine_ref": ref})
                self._task_id, self._decision = task_id, None
                self._stage = f"task {task_id} in {nxt['queue']}"
                while True:
                    await workflow.wait_condition(lambda: self._decision is not None or bool(self._events))
                    if self._decision is not None:
                        decision, self._decision, self._task_id = self._decision, None, None
                        nxt = await self._step("apply_decision", {"case_id": cid, "task_id": task_id,
                                                                  "decision": decision})
                        break
                    r = await self._step("customer_event", {"case_id": cid, "event": self._events.pop(0),
                                                            "open_task": task_id})
                    if r["next"] != "continue":
                        self._task_id = None
                        nxt = r
                        break

            else:   # "continue" outside a task — nothing to wait on, re-read the case
                nxt = await self._step("wait_lapsed", {"case_id": cid, "waiting_for": "none"})

        self._closed, self._stage = True, "closed"
        await deadline
        return {"case_id": cid, "tasks": self._tasks}

"""
Orkes Conductor workflow: askmybank_case — the Orkes twin of the Temporal CaseWorkflow.

Same shared steps (POST /case-steps/{step} on the Box-stack API); only the
orchestration differs. Each step returns {"next": "wait" | "task" | "close", …}
and the flow loops on it:

  orkes_open ─▶ DO_WHILE next != close
                 └ SWITCH next
                     wait ─▶ WAIT (duration = step's timeout; completed early by the router
                             with {event}) ─▶ orkes_after_wait
                     task ─▶ create_task ─▶ WAIT wait_decision (completed by the work queue
                             with {decision} or by the router with {event}) ─▶ orkes_after_task

Differences from Temporal, shown on purpose in the demo:
  • events that arrive between steps are parked on the case and drained before each wait
  • the resolution-deadline timer isn't modelled here (Temporal runs it in parallel)

Inputs: case_id, api_base_url, backoffice_key (passed by casework/orkes.py)
"""

WORKFLOW_NAME = "askmybank_case"
WORKFLOW_VERSION = 1

NEXT = "${workflow.variables.next}"


def _http(ref: str, step: str, args: dict) -> dict:
    return {
        "name": f"case_{step}",
        "taskReferenceName": ref,
        "type": "HTTP",
        "inputParameters": {
            "http_request": {
                "uri": "${workflow.input.api_base_url}/case-steps/" + step,
                "method": "POST",
                "body": {"args": args},
                "headers": {"Content-Type": "application/json", "X-Backoffice-Key": "${workflow.input.backoffice_key}"},
                "connectionTimeOut": 10_000,
                "readTimeOut": 29_000,
            }
        },
        "retryCount": 3,
    }


def _set_next(ref: str, source_ref: str) -> dict:
    return {"name": "set_next", "taskReferenceName": ref, "type": "SET_VARIABLE",
            "inputParameters": {"next": "${" + source_ref + ".output.response.body}"}}


WAIT_BRANCH = [
    {"name": "wait_customer", "taskReferenceName": "wait_customer", "type": "WAIT",
     "inputParameters": {"duration": "${workflow.variables.next.wait_duration}"}},
    _http("after_wait", "orkes_after_wait", {
        "case_id": "${workflow.input.case_id}",
        "waiting_for": "${workflow.variables.next.waiting_for}",
        "event": "${wait_customer.output.event}",
    }),
    _set_next("next_after_wait", "after_wait"),
]

TASK_BRANCH = [
    _http("create_task", "create_task", {
        "case_id": "${workflow.input.case_id}",
        "queue": "${workflow.variables.next.queue}",
        "assignee": "${workflow.variables.next.assignee}",
        "task_id": "${workflow.variables.next.task_id}",
        "iteration": "${case_loop.output.iteration}",
        "engine_ref": {"engine": "orkes", "workflow_id": "${workflow.workflowId}"},
    }),
    {"name": "wait_decision", "taskReferenceName": "wait_decision", "type": "WAIT", "inputParameters": {}},
    _http("after_task", "orkes_after_task", {
        "case_id": "${workflow.input.case_id}",
        "task_id": "${create_task.output.response.body.task_id}",
        "decision": "${wait_decision.output.decision}",
        "event": "${wait_decision.output.event}",
    }),
    _set_next("next_after_task", "after_task"),
]

WORKFLOW_DEF = {
    "name": WORKFLOW_NAME,
    "version": WORKFLOW_VERSION,
    "description": "AskMyBank card dispute / complaint case — Orkes twin of the Temporal CaseWorkflow",
    "ownerEmail": "noreply@askmybank.ai",
    "schemaVersion": 2,
    "inputParameters": ["case_id", "api_base_url", "backoffice_key"],
    "timeoutPolicy": "ALERT_ONLY",
    "timeoutSeconds": 0,
    "restartable": True,
    "tasks": [
        _http("open", "orkes_open", {"case_id": "${workflow.input.case_id}", "workflow_id": "${workflow.workflowId}"}),
        _set_next("next_after_open", "open"),
        {
            "name": "case_loop",
            "taskReferenceName": "case_loop",
            "type": "DO_WHILE",
            "inputParameters": {},
            # loop inputs are fixed when the loop is scheduled, so read the latest
            # "next" through an INLINE task that runs at the end of each iteration
            "loopCondition": "if ($.loop_check['result']) { false; } else { true; }",
            "loopOver": [
                {
                    "name": "route",
                    "taskReferenceName": "route",
                    "type": "SWITCH",
                    "evaluatorType": "value-param",
                    "expression": "switchCaseValue",
                    "inputParameters": {"switchCaseValue": "${workflow.variables.next.next}"},
                    "decisionCases": {"wait": WAIT_BRANCH, "task": TASK_BRANCH},
                    "defaultCase": [],
                },
                {
                    "name": "loop_check",
                    "taskReferenceName": "loop_check",
                    "type": "INLINE",
                    "inputParameters": {
                        "evaluatorType": "graaljs",
                        "next": NEXT,
                        "expression": "(function () { return $.next == null || $.next.next == 'close'; })();",
                    },
                },
            ],
        },
    ],
    "outputParameters": {"case_id": "${workflow.input.case_id}"},
}

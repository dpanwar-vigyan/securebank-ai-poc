"""Case workflow (disputes + complaints) — names shared by the Lambda and the worker.

Kept in step with casework/config.py; the worker image doesn't ship the casework package.
"""

WORKFLOW_NAME = "askmybank_case"
TASK_QUEUE = "askmybank-cases"

STEPS = ["case_open", "customer_event", "wait_lapsed", "create_task", "apply_decision", "deadline_breached"]

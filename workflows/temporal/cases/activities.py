"""Case activities — each invokes the Box-stack Lambda with {"source": "case_step"}.

The same steps are exposed to Orkes as HTTP tasks, so both engines run identical logic.
"""

import json
import os

import boto3
from botocore.config import Config
from temporalio import activity
from temporalio.exceptions import ApplicationError

from workflows.temporal.cases import STEPS

FUNCTION_NAME = os.environ.get("PIPELINE_FUNCTION_NAME", "")

_lambda = boto3.client(
    "lambda",
    region_name=os.environ.get("AWS_REGION", "us-east-1"),
    config=Config(read_timeout=120, connect_timeout=10, retries={"max_attempts": 0}),
)


def _invoke(step: str, args: dict) -> dict:
    resp = _lambda.invoke(
        FunctionName=FUNCTION_NAME,
        Payload=json.dumps({"source": "case_step", "step": step, "args": args}).encode(),
    )
    body = json.loads(resp["Payload"].read() or b"null")
    if resp.get("FunctionError"):
        body = body or {}
        raise ApplicationError(body.get("errorMessage", f"{step} failed"), type=body.get("errorType", "LambdaError"))
    return body


def _activity(step: str):
    @activity.defn(name=step)
    def run(args: dict) -> dict:
        return _invoke(step, args)
    return run


ACTIVITIES = [_activity(step) for step in STEPS]

"""DynamoDB case store — one on-demand table, single-table layout.

  pk=CASE#<id>   sk=META                 the case
  pk=CASE#<id>   sk=EVT#<ms>#<rand>      case_events (audit trail + early-event buffer)
  pk=CASE#<id>   sk=TASK#<task_id>       work_tasks
  pk=CUST#<id>   sk=TXN#<id>             mock card transactions
  pk=EMAIL#<id>  sk=META                 unmatched inbound email
  pk=SEQ         sk=<prefix>             id counters
  pk=SETTINGS    sk=META                 admin settings

Volumes are demo-sized, so list views scan with a filter rather than keep GSIs.
"""

import secrets
import time
from decimal import Decimal

import boto3
from boto3.dynamodb.conditions import Attr, Key

from casework.config import CASES_TABLE

_ddb = None


def table():
    global _ddb
    if _ddb is None:
        _ddb = boto3.resource("dynamodb").Table(CASES_TABLE)
    return _ddb


def to_ddb(v):
    if isinstance(v, float):
        return Decimal(str(round(v, 6)))
    if isinstance(v, dict):
        return {k: to_ddb(x) for k, x in v.items() if x is not None}
    if isinstance(v, (list, tuple)):
        return [to_ddb(x) for x in v]
    return v


def from_ddb(v):
    if isinstance(v, Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    if isinstance(v, dict):
        return {k: from_ddb(x) for k, x in v.items()}
    if isinstance(v, list):
        return [from_ddb(x) for x in v]
    return v


def _clean(item: dict) -> dict:
    return {k: v for k, v in from_ddb(item).items() if k not in ("pk", "sk", "entity")}


# ── ids and guardrails ────────────────────────────────────────────────────────
def next_id(prefix: str, start: int = 30000) -> str:
    r = table().update_item(
        Key={"pk": "SEQ", "sk": prefix},
        UpdateExpression="SET n = if_not_exists(n, :s) + :one",
        ExpressionAttributeValues={":s": start, ":one": 1},
        ReturnValues="UPDATED_NEW",
    )
    return f"{prefix}{int(r['Attributes']['n'])}"


def bump_daily_count() -> int:
    day = time.strftime("%Y-%m-%d", time.gmtime())
    r = table().update_item(
        Key={"pk": "SEQ", "sk": f"DAY#{day}"},
        UpdateExpression="ADD n :one SET expires_at = :exp",
        ExpressionAttributeValues={":one": 1, ":exp": int(time.time()) + 3 * 86400},
        ReturnValues="UPDATED_NEW",
    )
    return int(r["Attributes"]["n"])


# ── cases ─────────────────────────────────────────────────────────────────────
def put_case(case: dict) -> None:
    item = to_ddb({**case, "pk": f"CASE#{case['id']}", "sk": "META", "entity": "case", "version": 1})
    table().put_item(Item=item, ConditionExpression="attribute_not_exists(pk)")


def get_case(case_id: str) -> dict | None:
    r = table().get_item(Key={"pk": f"CASE#{case_id}", "sk": "META"})
    return _clean(r["Item"]) if "Item" in r else None


def require_case(case_id: str) -> dict:
    c = get_case(case_id)
    if not c:
        raise KeyError(f"Case {case_id} not found")
    return c


def update_case(case_id: str, remove: tuple = (), **fields) -> None:
    """SET the given fields (None → REMOVE) and bump version so screens can see the change."""
    sets, rems, names, values = ["version = version + :one"], [], {}, {":one": 1}
    for i, (k, v) in enumerate(fields.items()):
        names[f"#f{i}"] = k
        if v is None:
            rems.append(f"#f{i}")
        else:
            sets.append(f"#f{i} = :v{i}")
            values[f":v{i}"] = to_ddb(v)
    for j, k in enumerate(remove):
        names[f"#r{j}"] = k
        rems.append(f"#r{j}")
    expr = "SET " + ", ".join(sets) + (" REMOVE " + ", ".join(rems) if rems else "")
    table().update_item(Key={"pk": f"CASE#{case_id}", "sk": "META"}, UpdateExpression=expr,
                        ExpressionAttributeNames=names, ExpressionAttributeValues=values,
                        ConditionExpression="attribute_exists(pk)")


def list_cases() -> list[dict]:
    items, kw = [], {"FilterExpression": Attr("entity").eq("case")}
    while True:
        r = table().scan(**kw)
        items += [_clean(i) for i in r["Items"]]
        if "LastEvaluatedKey" not in r:
            return items
        kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]


# ── events ────────────────────────────────────────────────────────────────────
def add_event(case_id: str, kind: str, text: str, actor: str = "system", payload: dict | None = None,
              at: float | None = None) -> dict:
    t = at if at is not None else time.time()
    ev = {"t": t, "kind": kind, "text": text, "actor": actor}
    if payload:
        ev["payload"] = payload
    table().put_item(Item=to_ddb({**ev, "pk": f"CASE#{case_id}",
                                  "sk": f"EVT#{int(t * 1000):014d}#{secrets.token_hex(2)}", "entity": "event"}))
    return ev


def events(case_id: str) -> list[dict]:
    r = table().query(KeyConditionExpression=Key("pk").eq(f"CASE#{case_id}") & Key("sk").begins_with("EVT#"))
    return [_clean(i) for i in r["Items"]]


# ── work tasks ────────────────────────────────────────────────────────────────
def put_task(case_id: str, task: dict) -> bool:
    """Idempotent: the task id is derived from the workflow, so a retried step can't duplicate it."""
    try:
        table().put_item(Item=to_ddb({**task, "pk": f"CASE#{case_id}", "sk": f"TASK#{task['task_id']}", "entity": "task"}),
                         ConditionExpression="attribute_not_exists(pk)")
        return True
    except table().meta.client.exceptions.ConditionalCheckFailedException:
        return False


def get_task(case_id: str, task_id: str) -> dict | None:
    r = table().get_item(Key={"pk": f"CASE#{case_id}", "sk": f"TASK#{task_id}"})
    return _clean(r["Item"]) if "Item" in r else None


def update_task(case_id: str, task_id: str, **fields) -> None:
    names = {f"#f{i}": k for i, k in enumerate(fields)}
    values = {f":v{i}": to_ddb(v) for i, v in enumerate(fields.values())}
    table().update_item(Key={"pk": f"CASE#{case_id}", "sk": f"TASK#{task_id}"},
                        UpdateExpression="SET " + ", ".join(f"#f{i} = :v{i}" for i in range(len(fields))),
                        ExpressionAttributeNames=names, ExpressionAttributeValues=values)


# ── card transactions (mock card system) ─────────────────────────────────────
def put_transactions(customer_id: str, txns: list[dict]) -> None:
    with table().batch_writer() as b:
        for t in txns:
            b.put_item(Item=to_ddb({**t, "pk": f"CUST#{customer_id}", "sk": f"TXN#{t['id']}", "entity": "txn"}))


def transactions(customer_id: str) -> list[dict]:
    r = table().query(KeyConditionExpression=Key("pk").eq(f"CUST#{customer_id}") & Key("sk").begins_with("TXN#"))
    return sorted((_clean(i) for i in r["Items"]), key=lambda t: -t["date"])


def get_transaction(customer_id: str, txn_id: str) -> dict | None:
    r = table().get_item(Key={"pk": f"CUST#{customer_id}", "sk": f"TXN#{txn_id}"})
    return _clean(r["Item"]) if "Item" in r else None


# ── unmatched email ───────────────────────────────────────────────────────────
def put_email(email: dict) -> None:
    table().put_item(Item=to_ddb({**email, "pk": f"EMAIL#{email['id']}", "sk": "META", "entity": "email"}))


def get_email(email_id: str) -> dict | None:
    r = table().get_item(Key={"pk": f"EMAIL#{email_id}", "sk": "META"})
    return _clean(r["Item"]) if "Item" in r else None


def delete_email(email_id: str) -> None:
    table().delete_item(Key={"pk": f"EMAIL#{email_id}", "sk": "META"})


def list_emails() -> list[dict]:
    r = table().scan(FilterExpression=Attr("entity").eq("email"))
    return sorted((_clean(i) for i in r["Items"]), key=lambda e: e["received_at"])


# ── settings ──────────────────────────────────────────────────────────────────
# autonomy is the TwinTrack dial: manual (kill switch — AI paused) | assist (AI recommends,
# people decide) | express (low-risk cases straight through)
DEFAULT_SETTINGS = {"default_engine": "temporal", "fast_time": False, "autonomy": "express"}


def settings() -> dict:
    r = table().get_item(Key={"pk": "SETTINGS", "sk": "META"})
    return {**DEFAULT_SETTINGS, **(_clean(r["Item"]) if "Item" in r else {})}


def save_settings(**fields) -> dict:
    s = {**settings(), **fields}
    table().put_item(Item=to_ddb({**s, "pk": "SETTINGS", "sk": "META"}))
    return s


# ── demo reset ────────────────────────────────────────────────────────────────
def wipe(keep_settings: bool = True) -> int:
    """Delete every case, event, task, transaction and email (not counters or settings)."""
    n, kw = 0, {"ProjectionExpression": "pk, sk"}
    with table().batch_writer() as b:
        while True:
            r = table().scan(**kw)
            for i in r["Items"]:
                if i["pk"] == "SEQ" or (keep_settings and i["pk"] == "SETTINGS"):
                    continue
                b.delete_item(Key={"pk": i["pk"], "sk": i["sk"]})
                n += 1
            if "LastEvaluatedKey" not in r:
                return n
            kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]

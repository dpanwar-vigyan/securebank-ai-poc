"""Evidence rules and triage.

compare() stands in for "Box AI Extract → compare with the card transaction" until phase 4
wires Box AI in; the fields it reads are the ones Box AI Extract will return.
"""

import re
import time

from casework.config import AUTO_REFUND_LIMIT, DAY


def money(n: float) -> str:
    return f"${n:,.2f}"


def short_date(t: float | None) -> str:
    return time.strftime("%-d %b", time.gmtime(t)) if t else "—"


def sample_voucher(reason: str, txn: dict, consistent: bool) -> dict | None:
    """Demo vouchers: A supports the claim, B doesn't."""
    base = {"merchant": txn["merchant"], "date": txn["date"], "ref": "R-" + txn["id"][-5:]}
    if reason == "wrong_amount":
        return {**base, "doc_type": "Receipt", "amount": round(txn["amount"] * 0.7, 2) if consistent else txn["amount"],
                "note": "Agreed price on receipt" if consistent else "Receipt total matches the charge"}
    if reason == "charged_twice":
        return {**base, "doc_type": "Receipt", "amount": txn["amount"], "count": 1 if consistent else 2,
                "note": "Single purchase on receipt" if consistent else "Two purchases on receipt"}
    if reason == "goods_not_received":
        v = {**base, "doc_type": "Order confirmation", "amount": txn["amount"], "delivery_due": txn["date"] + 2 * DAY,
             "note": "Delivery promised within 2 days" if consistent else "Courier shows signed for"}
        if not consistent:
            v["delivered"] = txn["date"] + 3 * DAY
        return v
    if reason == "subscription":
        return {**base, "doc_type": "Cancellation email", "amount": txn["amount"],
                "cancelled_on": txn["date"] - 20 * DAY if consistent else txn["date"] + DAY,
                "note": "Membership cancelled" if consistent else "Cancellation confirmed"}
    return None


def compare(reason: str, txn: dict, v: dict) -> dict:
    checks = []
    same_merchant = v["merchant"].lower() == txn["merchant"].lower()
    checks.append({"label": "Merchant", "txn": txn["merchant"], "voucher": v["merchant"], "ok": same_merchant})
    supports, why = False, "No voucher needed"
    if reason == "wrong_amount":
        supports = v["amount"] < txn["amount"]
        checks.append({"label": "Amount", "txn": money(txn["amount"]), "voucher": money(v["amount"]), "ok": supports})
        why = f"Overcharged by {money(txn['amount'] - v['amount'])}" if supports else "Voucher matches the amount charged"
    elif reason == "charged_twice":
        n = v.get("count", 1)
        supports = n == 1
        checks.append({"label": "Purchases on voucher", "txn": "2 charges", "voucher": f"{n} purchase{'s' if n > 1 else ''}", "ok": supports})
        why = "Voucher shows one purchase, card shows two" if supports else "Voucher shows two separate purchases"
    elif reason == "goods_not_received":
        supports = bool(v.get("delivery_due")) and v["delivery_due"] < time.time() and not v.get("delivered")
        checks.append({"label": "Delivery", "txn": "Paid " + short_date(txn["date"]),
                       "voucher": ("Signed for " + short_date(v["delivered"])) if v.get("delivered") else "Due " + short_date(v.get("delivery_due")),
                       "ok": supports})
        why = "Promised delivery date has passed" if supports else "Merchant shows the goods as delivered"
    elif reason == "subscription":
        supports = bool(v.get("cancelled_on")) and v["cancelled_on"] < txn["date"]
        checks.append({"label": "Cancellation", "txn": "Charged " + short_date(txn["date"]),
                       "voucher": "Cancelled " + short_date(v.get("cancelled_on")), "ok": supports})
        why = "Cancelled before the charge" if supports else "Cancelled after the charge"
    return {"supports": supports and same_merchant, "why": why, "checks": checks}


def refund_amount(case: dict) -> float:
    v = case.get("voucher")
    if case.get("reason") == "wrong_amount" and v and v["amount"] < case["txn"]["amount"]:
        return round(case["txn"]["amount"] - v["amount"], 2)
    return case["txn"]["amount"]


def route_after_voucher(case: dict, cmp: dict) -> str:
    """auto_refund | chargeback | disputes"""
    if cmp["supports"] and case["txn"]["amount"] <= AUTO_REFUND_LIMIT:
        return "auto_refund"
    if cmp["supports"] and case["reason"] == "goods_not_received":
        return "chargeback"
    return "disputes"


_VULNERABLE = re.compile(r"hardship|lost my job|unwell|illness|bereave|passed away|deceased|domestic|scam|vulnerable|carer|disab")
_HIGH = re.compile(r"fraud|stolen|discriminat|ombudsman|afca")


def triage_rules(category: str, description: str, outcome: str) -> dict:
    text = f"{description} {outcome}".lower()
    vulnerable = bool(_VULNERABLE.search(text))
    high = vulnerable or bool(_HIGH.search(text))
    return {"category": category, "severity": "High" if high else ("Low" if category == "Service" else "Medium"),
            "vulnerable": vulnerable, "method": "rules"}


def triage_llm(category: str, description: str, outcome: str) -> dict:
    """Complaint triage by Nova Lite. Any failure falls back to the keyword rules, so the
    workflow never stalls on the model (budget stop, throttling, bad JSON)."""
    import json
    import os
    fallback = triage_rules(category, description, outcome)
    prompt = (
        "You triage customer complaints for a retail bank. Read the complaint and reply with JSON only:\n"
        '{"severity": "High|Medium|Low", "vulnerable": true|false, "summary": "one plain sentence", '
        '"reason": "why, in under 15 words"}\n'
        "vulnerable = true if there are signs of financial hardship, illness, bereavement, family violence, "
        "a scam, disability or similar. Severity High for vulnerability, fraud, legal or regulator threats.\n\n"
        f"Category chosen by customer: {category}\nComplaint: {description[:1500]}\nWants: {outcome[:300]}"
    )
    try:
        import boto3
        client = boto3.client("bedrock-runtime", region_name=os.getenv("BEDROCK_REGION", "us-east-1"))
        resp = client.invoke_model(
            modelId=os.getenv("LLM_MODEL", "us.amazon.nova-lite-v1:0"), contentType="application/json",
            body=json.dumps({"messages": [{"role": "user", "content": [{"text": prompt}]}],
                             "inferenceConfig": {"maxTokens": 200, "temperature": 0.0}}))
        raw = json.loads(resp["body"].read())["output"]["message"]["content"][0]["text"]
        got = json.loads(re.search(r"\{.*\}", raw, re.DOTALL).group(0))
        sev = str(got.get("severity", "")).title()
        vulnerable = bool(got.get("vulnerable")) or fallback["vulnerable"]     # keyword screen stays as a safety net
        return {"category": category, "severity": "High" if vulnerable else (sev if sev in ("High", "Medium", "Low") else fallback["severity"]),
                "vulnerable": vulnerable, "summary": str(got.get("summary", ""))[:300],
                "reason": str(got.get("reason", ""))[:160], "method": "nova-lite"}
    except Exception as e:
        print(f"[cases] triage model failed, using rules: {type(e).__name__}: {e}")
        return {**fallback, "method": "rules-fallback"}

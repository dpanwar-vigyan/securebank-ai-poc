#!/usr/bin/env python3
"""
Parity test — run the same dispute scenarios on Temporal and Orkes against the live
Box-stack API and check both engines land every case in the same final state.

    python3 test_case_parity.py            # quick scenarios (~1 min)
    python3 test_case_parity.py --timers   # adds "no voucher → wait lapses" in fast time (~11 min)

Creates fictional demo cases (wiped by the nightly reset). Restores the admin settings.
"""

import json
import sys
import time
import urllib.request

API = "https://5kgrkt1kdk.execute-api.us-east-1.amazonaws.com"


def call(method, path, body=None):
    req = urllib.request.Request(API + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def wait_for(case_id, pred, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        c = call("GET", f"/cases/{case_id}")
        if pred(c):
            return c
        time.sleep(1.5)
    raise AssertionError(f"{case_id} stuck at {c['stage']} / {c.get('open_task')}")


def lodge(txn, reason, evidence):
    return call("POST", "/cases", {"type": "dispute", "customer_id": "CUS-1001", "txn_id": txn, "reason": reason,
                                   "description": "parity test", "evidence": evidence})["id"]


def scenario_match():
    cid = lodge("TXN-88213", "charged_twice", "consistent")
    return wait_for(cid, lambda c: c["stage"] != "new")


def scenario_mismatch_then_decide():
    cid = lodge("TXN-88207", "wrong_amount", "inconsistent")
    c = wait_for(cid, lambda c: c.get("open_task"))
    assert c["stage"] == "disputes", c["stage"]
    call("POST", f"/work/cases/{cid}/claim", {"who": "Sam Patel"})
    call("POST", f"/work/cases/{cid}/complete", {"who": "Sam Patel", "task_id": c["open_task"], "action": "escalate", "note": "parity"})
    c = wait_for(cid, lambda x: x["stage"] == "approvals" and x.get("open_task"))
    call("POST", f"/work/cases/{cid}/complete", {"who": "Jordan Lee", "task_id": c["open_task"], "action": "approve"})
    return wait_for(cid, lambda x: x["stage"] in ("resolved", "declined"))


def scenario_email_later():
    cid = lodge("TXN-88175", "subscription", "email")
    wait_for(cid, lambda c: c["stage"] == "waiting")
    call("POST", f"/cases/{cid}/events", {"kind": "voucher", "consistent": True})
    return wait_for(cid, lambda c: c["stage"] in ("resolved", "declined"))


def scenario_voucher_lapses():
    cid = lodge("TXN-88188", "goods_not_received", "email")
    return wait_for(cid, lambda c: c.get("open_task") and c["stage"] == "disputes", timeout=13 * 60)


SCENARIOS = [("receipt supports claim → auto-refund", scenario_match, "resolved"),
             ("receipt doesn't support → investigate → escalate → approve", scenario_mismatch_then_decide, "resolved"),
             ("voucher emailed later → auto-refund", scenario_email_later, "resolved")]


def main():
    timers = "--timers" in sys.argv
    before = call("GET", "/work")["settings"]
    if timers:
        SCENARIOS.append(("no voucher → 10-day wait lapses (fast time) → investigation", scenario_voucher_lapses, "disputes"))
        call("POST", "/work/admin/settings", {"fast_time": True})
    results, ok = {}, True
    try:
        for engine in ("temporal", "orkes"):
            call("POST", "/work/admin/settings", {"default_engine": engine})
            for name, fn, expected in SCENARIOS:
                t0 = time.time()
                try:
                    c = fn()
                    results[(engine, name)] = (c["stage"], c["id"], time.time() - t0)
                except Exception as e:
                    results[(engine, name)] = (f"ERROR {e}", "", time.time() - t0)
    finally:
        call("POST", "/work/admin/settings", {"default_engine": before["default_engine"], "fast_time": before["fast_time"]})

    print(f"\n{'scenario':62} {'Temporal':22} {'Orkes':22} parity")
    for name, _, expected in SCENARIOS:
        t, o = results[("temporal", name)], results[("orkes", name)]
        same = t[0] == o[0] == expected
        ok &= same
        print(f"{name:62} {t[0] + ' ' + t[1]:22} {o[0] + ' ' + o[1]:22} {'✓' if same else '✗'}")
    print("\nPARITY OK" if ok else "\nPARITY FAILED")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()

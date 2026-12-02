"""Shared constants for the case accelerator. Timers are illustrative demo values."""

import os

CASES_TABLE = os.getenv("CASES_TABLE", "askmybank-cases")

DAY = 86400
FAST_DAY = 60                 # demo time: one "day" lasts a minute

AUTO_REFUND_LIMIT = 250.0
VOUCHER_WAIT_DAYS = 10
INFO_WAIT_DAYS = 14
DISPUTE_RESOLVE_DAYS = 45
COMPLAINT_RESOLVE_DAYS = 30   # standard final-response timeframe

DAILY_CASE_CAP = int(os.getenv("DAILY_CASE_CAP", "300"))   # public demo guardrail

TEMPORAL_CASE_WORKFLOW = "askmybank_case"
TEMPORAL_CASE_QUEUE = "askmybank-cases"
ORKES_CASE_WORKFLOW = "askmybank_case"

ENGINES = ("temporal", "orkes")

REASONS = {
    "not_recognised":     {"label": "I don't recognise this transaction", "short": "Not recognised", "needs_voucher": False},
    "charged_twice":      {"label": "I was charged twice", "short": "Charged twice", "needs_voucher": True},
    "wrong_amount":       {"label": "I was charged the wrong amount", "short": "Wrong amount", "needs_voucher": True},
    "goods_not_received": {"label": "I didn't receive the goods or service", "short": "Goods not received", "needs_voucher": True},
    "subscription":       {"label": "I cancelled this subscription", "short": "Cancelled subscription", "needs_voucher": True},
}

QUEUES = ("disputes", "chargeback", "complaints", "approvals")   # staff work queues
STAGES = QUEUES + ("new", "waiting", "resolved", "declined")

CUSTOMERS = {
    "CUS-1001": {"name": "Alex Chen",  "card": "Visa •••• 4821"},
    "CUS-1002": {"name": "Priya Nair", "card": "Mastercard •••• 1907"},
    "CUS-1003": {"name": "Tom Walsh",  "card": "Visa •••• 6650"},
    "CUS-1004": {"name": "Mei Lin",    "card": "Visa •••• 3312"},
    "CUS-1005": {"name": "Sam Okafor", "card": "Mastercard •••• 7024"},
}

STAFF = {
    "Sam Patel":  {"role": "investigator"},
    "Jordan Lee": {"role": "lead"},
}

# actions a staff member may take, by queue
ACTIONS = {
    "disputes":   ("refund", "chargeback", "request_info", "escalate", "decline"),
    "chargeback": ("chargeback_won", "chargeback_lost"),
    "complaints": ("send_for_approval", "request_info"),
    "approvals":  ("approve", "send_back"),
}

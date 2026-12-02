#!/usr/bin/env python3
"""
Register the Orkes case workflow (disputes + complaints) — separate from
register_workflows.py so the document pipeline definitions are left alone.

    python3 -m workflows.orkes.register_case_workflow
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from workflows.orkes.config import ORKES_API_URL, orkes_request
from workflows.orkes.workflows.case_workflow import WORKFLOW_DEF

if __name__ == "__main__":
    print(f"Registering {WORKFLOW_DEF['name']} v{WORKFLOW_DEF['version']} on {ORKES_API_URL}")
    orkes_request("PUT", "/metadata/workflow", [WORKFLOW_DEF])
    got = orkes_request("GET", f"/metadata/workflow/{WORKFLOW_DEF['name']}")
    print("Registered:", got.get("name"), "v", got.get("version"), "·", len(got.get("tasks", [])), "top-level tasks")

# AskMyBank — Project Backlog

Tracked as we go. `[x]` done · `[~]` in progress · `[ ]` not started.
Update this file in the same commit as the work it tracks.

---

## Card Disputes & Complaints accelerator

Design: [disputes/architecture.html](disputes/architecture.html) (online at askmybank.ai/disputes/architecture.html)

**Decisions so far**
- Disputes run on **both** Temporal and Orkes from the same shared Lambda steps. Each case is pinned to one engine at creation (`cases.engine`); the admin setting only sets the default for new cases. No mid-flight switching — cut over by draining.
- One event router sends customer, email and staff events to the right engine. Every event is also written to `case_events`, so the Orkes flow can pick up events that arrive before it reaches its wait step.
- Steps return what to do next (`wait` / `task` / `close`); each engine only loops on that, so business logic exists once.
- Human work goes through our own work queue (`work_tasks`) with an adapter per engine. Appian, Pega or ServiceNow can replace the operations console behind the same interface.
- Email intake is push-based (SES inbound on a subdomain), correlated by plus-addressing (`case+DSP00012@…`). No poller.
- Screens use a fictional bank brand: customer portal in red, operations console in grey panels on white.

### Phase 0 — Design and prototype (done 2026-12-01)
- [x] Architecture document online, linked from the home page
- [x] Customer portal prototype (`disputes/portal.html`): dispute a transaction, make a complaint, my cases
- [x] Operations console prototype (`disputes/ops.html`): queues, case workspace, team lead view, admin
- [x] Prototype ran on fake data in the browser (replaced by the real API in phase 1)

### Phase 1 — Shared core (done 2026-12-02)
- [x] Case store — **DynamoDB** single table (`askmybank-box` stack): cases, case_events, work_tasks, mock card transactions. Changed from MotherDuck: case handling is transactional (small reads/updates per click), on-demand DynamoDB costs ~nothing at demo volume and has no compute meter. Analytics on cases can still go to MotherDuck.
- [x] Case API: `POST /cases`, `GET /cases/{id}`, `GET /cases/{id}/customer`, `GET /customers/{id}/cases`
- [x] Mock card-transactions API: `GET /customers/{id}/transactions`
- [x] Event router: `POST /cases/{id}/events` → engine by `case.engine`
- [x] Work queue API: `GET /work`, `POST /work/next`, `POST /work/cases/{id}/claim`, `POST /work/cases/{id}/complete`; stale tasks cancelled when new evidence arrives
- [x] Admin: default engine, fast demo time (1 day = 1 minute), simulate unmatched email, reset
- [x] Portal and console on the real API (browser store removed)
- [x] Guardrails: `POST /cases` throttled 1/s burst 5, daily case cap (300), nightly reset 14:00 UTC, reset rate-limited
- Code: `casework/` (store, rules, steps, service, engines, orkes, api)

### Phase 2 — Temporal case workflow (done 2026-12-02)
- [x] `CaseWorkflow` (`workflows/temporal/cases/`) on the existing Fargate worker, queue `askmybank-cases`; one workflow per case (disputes **and** complaints)
- [x] Signal `case_event` (voucher, reply); Update `decide` with a validator (stale decisions rejected)
- [x] Timers: voucher wait (10 days), info wait (14 days), resolution deadline in parallel → flagged overdue
- [x] Routing: auto-refund (≤ $250 and evidence supports), investigation, chargeback, approvals
- [x] "Open in Temporal" deep link (needs access to the namespace)

### Phase 3 — Orkes case workflow (done 2026-12-02)
- [x] Orkes workflow `askmybank_case` v1 (`workflows/orkes/workflows/case_workflow.py`, register with `python3 -m workflows.orkes.register_case_workflow`); document_pipeline untouched
- [x] Events between steps parked on the case (`pending_events`) and drained before the next wait
- [x] Orkes keys on the Box stack Lambda (from `.env` via `deploy_box.sh`)
- [x] "Open in Orkes" deep link
- [x] Parity test `test_case_parity.py` — auto-refund, investigate → escalate → approve, email-later: same final state on both engines; `--timers` adds the voucher-wait lapse in fast time
- [ ] Orkes: resolution-deadline timer not modelled (Temporal has it) — fork branch or scheduled sweep

### TwinTrack automation dial (done 2026-12-02)
- [x] Admin dial `autonomy`: **Manual** (kill switch — AI paused, every case to a person, workflows keep running) / **Assist** (AI recommends, a person decides) / **Express** (low-risk straight through)
- [x] Applies at the next step of every case, including running ones; console shows a kill-switch / assist banner; reset restores Express
- [ ] Per-step dial (e.g. triage on Express while refunds stay on Assist) and an auto-refund limit setting
- [x] LinkedIn video (~100 s, narrated, subtitled) — sources kept locally in `linkedin/disputes-video/` (not committed, like the other LinkedIn media)

### Phase 4 — Email intake and Box AI
- [ ] SES inbound on a subdomain; MX record in Cloudflare (main domain mail untouched)
- [ ] Inbound Lambda: parse MIME, correlate case, store voucher in the Box case folder, emit event
- [ ] Unmatched email → triage queue
- [ ] Box AI Extract on vouchers (needs the **Manage AI** scope on the Box app + re-authorise)
- [ ] "Ask about this case" via Box AI Ask over the case folder
- [ ] Sample receipts (matching / mismatched) for the public demo

### Phase 5 — Complaints workflow
- [x] Complaints flow on the same case workflow (both engines): triage → investigate → draft → team lead approval → final response
- [x] 30-day final-response deadline (Temporal timer)
- [x] Model-based triage with Nova Lite, as a workflow step; falls back to keyword rules if the model fails (2026-12-02)
- [ ] Model-drafted response for the investigator to edit

### Phase 6 — Appian adapter (optional)
- [ ] Check whether the Appian learning environment allows Web APIs + API keys
- [ ] Upgrade the existing `appian/` polling design to push (create task via Web API, callback on completion)
- [ ] Appian as a second inbox behind the work queue interface

---

## Platform backlog (carried over)

- [ ] Chat UI still labels analytics answers "ClickHouse" and uses query_type `clickhouse_nl_sql` (MotherDuck is live)
- [ ] CloudFormation drift on the `askmybank-api` stack (function recreated by hand during the container move)
- [ ] Prod samconfig `AnalyticsDbBackend` may still say clickhouse — check before the next prod deploy
- [ ] Box pipeline: re-index when a new file version is uploaded (s3vec skips an existing doc_id)
- [ ] Box pipeline: handle delete / trash events
- [ ] Tighten the Box answer prompt
- [ ] Optional: Cloudflare Turnstile, or put the API behind Cloudflare
- [ ] ClickHouse password reset if ClickHouse is ever resumed
- [ ] EventBridge drain schedule back to `rate(30 minutes)` before production
- [ ] Wire S3 event notification: `banking-docs-poc-qahftr` → `askmybank-pipeline-prod` SQS

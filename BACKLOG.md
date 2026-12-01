# AskMyBank — Project Backlog

Tracked as we go. `[x]` done · `[~]` in progress · `[ ]` not started.
Update this file in the same commit as the work it tracks.

---

## Card Disputes & Complaints accelerator

Design: [disputes/architecture.html](disputes/architecture.html) (online at askmybank.ai/disputes/architecture.html)

**Decisions so far**
- Disputes run on **both** Temporal and Orkes from the same shared Lambda steps. Each case is pinned to one engine at creation (`cases.engine`); the admin setting only sets the default for new cases. No mid-flight switching — cut over by draining.
- One event router sends customer, email and staff events to the right engine. Every event is also written to `case_events`, so the Orkes flow can pick up events that arrive before it reaches its wait step.
- Human work goes through our own work queue (`work_tasks`) with an adapter per engine. Appian, Pega or ServiceNow can replace the operations console behind the same interface.
- Email intake is push-based (SES inbound on a subdomain), correlated by plus-addressing (`case+DSP00012@…`). No poller.
- Screens use a fictional bank brand: customer portal in red, operations console in grey panels on white.

### Phase 0 — Design and prototype
- [x] Architecture document online, linked from the home page
- [x] Customer portal prototype (`disputes/portal.html`): dispute a transaction, make a complaint, my cases
- [x] Operations console prototype (`disputes/ops.html`): queues, case workspace, team lead view, admin
- [x] Prototype runs on fake data in the browser; portal and console share state across tabs

### Phase 1 — Shared core
- [ ] Case tables in MotherDuck: `cases`, `case_events`, `work_tasks`, `card_transactions` (mock)
- [ ] Case API: `POST /cases`, `GET /cases/{id}`, `GET /customers/{id}/cases`
- [ ] Mock card-transactions API: `GET /customers/{id}/transactions`
- [ ] Event router: `POST /cases/{id}/events` → engine by `cases.engine`
- [ ] Work queue API: `GET /tasks`, `POST /tasks/{id}/claim`, `POST /tasks/{id}/complete`, cancel on stale
- [ ] Admin settings: default engine, demo reset
- [ ] Wire portal and console to the real APIs (replace the browser store)
- [ ] Guardrails: route throttles, upload limits, nightly demo reset

### Phase 2 — Temporal dispute workflow
- [ ] `CardDisputeWorkflow` on the Box stack worker (signals/Updates for voucher, merchant response, decision)
- [ ] Timers: acknowledgement, voucher wait, resolution deadline (illustrative values)
- [ ] Routing: auto-resolve, investigation, chargeback
- [ ] "Open in Temporal" deep link from the case workspace

### Phase 3 — Orkes dispute workflow
- [ ] Orkes dispute workflow definition (new workflow name; document_pipeline v4 untouched)
- [ ] Pre-wait check of `case_events` for early-arriving events
- [ ] Orkes keys added to the Box stack Lambda
- [ ] "Open in Orkes" deep link
- [ ] Parity test: same three scenarios on both engines, same final state (match → auto-resolve, mismatch → investigator, no voucher → deadline)

### Phase 4 — Email intake and Box AI
- [ ] SES inbound on a subdomain; MX record in Cloudflare (main domain mail untouched)
- [ ] Inbound Lambda: parse MIME, correlate case, store voucher in the Box case folder, emit event
- [ ] Unmatched email → triage queue
- [ ] Box AI Extract on vouchers (needs the **Manage AI** scope on the Box app + re-authorise)
- [ ] "Ask about this case" via Box AI Ask over the case folder
- [ ] Sample receipts (matching / mismatched) for the public demo

### Phase 5 — Complaints workflow
- [ ] Complaints flow: AI triage (category, severity, vulnerability flag) → investigate → approve response
- [ ] 1-business-day acknowledgement and 30-day final-response clocks
- [ ] Engine choice for complaints (both, or one — decide after disputes)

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

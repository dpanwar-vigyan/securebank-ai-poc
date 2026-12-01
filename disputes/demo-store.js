/* AskMyBank — Disputes & Complaints prototype store.
 * Fictional data only. Everything lives in this browser (localStorage), so the
 * customer portal and the operations console share state across tabs.
 * A small rules engine stands in for the Temporal / Orkes workflows until
 * phase 1–3 replace it with real APIs.
 */
(function () {
  const KEY = 'amb-disputes-v1';
  const DAY = 86400000;

  const ENGINES = {
    temporal: { label: 'Temporal', signal: n => `Signal ${n} sent to workflow` },
    orkes:    { label: 'Orkes',    signal: n => `Completed waiting task ${n}` },
  };

  const CUSTOMERS = {
    'CUS-1001': { name: 'Alex Chen',   card: 'Visa •••• 4821' },
    'CUS-1002': { name: 'Priya Nair',  card: 'Mastercard •••• 1907' },
    'CUS-1003': { name: 'Tom Walsh',   card: 'Visa •••• 6650' },
    'CUS-1004': { name: 'Mei Lin',     card: 'Visa •••• 3312' },
    'CUS-1005': { name: 'Sam Okafor',  card: 'Mastercard •••• 7024' },
  };

  const REASONS = {
    not_recognised:    { label: "I don't recognise this transaction", short: 'Not recognised', needsVoucher: false },
    charged_twice:     { label: 'I was charged twice', short: 'Charged twice', needsVoucher: true },
    wrong_amount:      { label: 'I was charged the wrong amount', short: 'Wrong amount', needsVoucher: true },
    goods_not_received:{ label: "I didn't receive the goods or service", short: 'Goods not received', needsVoucher: true },
    subscription:      { label: 'I cancelled this subscription', short: 'Cancelled subscription', needsVoucher: true },
  };

  const QUEUES = {
    triage:      { label: 'Unmatched email', hint: 'Emails we could not link to a case' },
    disputes:    { label: 'Disputes – investigation', hint: 'Evidence doesn’t settle it, or unauthorised' },
    chargeback:  { label: 'Chargeback', hint: 'Raised with the merchant or card scheme' },
    complaints:  { label: 'Complaints', hint: 'Investigate and draft a response' },
    approvals:   { label: 'Approvals', hint: 'Team lead sign-off' },
    waiting:     { label: 'Waiting on customer', hint: 'Paused until the customer replies' },
  };

  const AUTO_REFUND_LIMIT = 250;     // illustrative
  const VOUCHER_WAIT_DAYS = 10;      // illustrative
  const DISPUTE_RESOLVE_DAYS = 45;   // illustrative
  const COMPLAINT_RESOLVE_DAYS = 30; // standard final-response timeframe

  // ── persistence ────────────────────────────────────────────────────────────
  let memory = null;
  function load() {
    try { const raw = localStorage.getItem(KEY); if (raw) return JSON.parse(raw); } catch (e) {}
    return memory;
  }
  function save(s) {
    memory = s;
    try { localStorage.setItem(KEY, JSON.stringify(s)); } catch (e) {}
  }
  function state() {
    let s = load();
    if (!s || s.version !== 1) { s = seed(); save(s); }
    return s;
  }

  // ── clock (admin can fast-forward the demo) ────────────────────────────────
  const now = s => Date.now() + (s.clockOffsetDays || 0) * DAY;

  // ── seed data ──────────────────────────────────────────────────────────────
  function txns(base) {
    const d = n => base - n * DAY;
    return [
      { id: 'TXN-88213', date: d(1),  merchant: 'StreamBox Plus',      amount: 22.99,  category: 'Subscription' },
      { id: 'TXN-88212', date: d(1),  merchant: 'StreamBox Plus',      amount: 22.99,  category: 'Subscription' },
      { id: 'TXN-88207', date: d(3),  merchant: 'Harbour Electronics', amount: 649.00, category: 'Shopping' },
      { id: 'TXN-88199', date: d(4),  merchant: 'Cafe Lune',           amount: 48.50,  category: 'Dining' },
      { id: 'TXN-88188', date: d(6),  merchant: 'QuickParcel Online',  amount: 189.95, category: 'Shopping' },
      { id: 'TXN-88175', date: d(8),  merchant: 'Urban Fitness',       amount: 64.00,  category: 'Subscription' },
      { id: 'TXN-88160', date: d(9),  merchant: 'Metro Fuel',          amount: 91.37,  category: 'Transport' },
      { id: 'TXN-88141', date: d(12), merchant: 'Coastal Hotels',      amount: 412.00, category: 'Travel' },
      { id: 'TXN-88120', date: d(14), merchant: 'NXP*DIGI SVCS LTD',   amount: 129.00, category: 'Other' },
      { id: 'TXN-88102', date: d(16), merchant: 'Northside Grocers',   amount: 156.20, category: 'Groceries' },
    ];
  }

  function seed() {
    const t = Date.now();
    const s = {
      version: 1, clockOffsetDays: 0,
      settings: { defaultEngine: 'temporal' },
      seq: { DSP: 30008, CMP: 30004, TSK: 500 },
      transactions: { 'CUS-1001': txns(t) },
      cases: [], emails: [],
    };
    const mk = (o) => {
      const c = Object.assign({
        events: [], assignee: null, decision: null, voucher: null, compare: null, triage: null,
      }, o);
      s.cases.push(c);
      return c;
    };
    const ev = (c, daysAgo, kind, text, actor) => c.events.push({ t: t - daysAgo * DAY, kind, text, actor: actor || 'system' });

    let c = mk({ id: 'DSP30001', type: 'dispute', customerId: 'CUS-1002', engine: 'temporal', stage: 'disputes',
      createdAt: t - 6 * DAY, dueAt: t + 39 * DAY, reason: 'wrong_amount', description: 'Quoted $180 for the repair, charged $310.',
      txn: { id: 'TXN-77310', date: t - 9 * DAY, merchant: 'FixIt Phone Repairs', amount: 310 } });
    c.voucher = { source: 'upload', docType: 'Repair quote', merchant: 'FixIt Phone Repairs', date: t - 10 * DAY, amount: 310, ref: 'Q-5521', note: 'Quote total $310 incl. screen + battery' };
    c.compare = compare(c);
    ev(c, 6, 'created', 'Dispute lodged in the customer portal', 'customer');
    ev(c, 6, 'engine', 'Temporal workflow started (dispute-DSP30001)');
    ev(c, 6, 'voucher', 'Voucher uploaded → Box /Disputes/DSP30001/quote.pdf');
    ev(c, 6, 'ai', 'Box AI Extract: merchant, date, amount, reference');
    ev(c, 6, 'route', 'Evidence doesn’t support the claim → Disputes – investigation');

    c = mk({ id: 'DSP30002', type: 'dispute', customerId: 'CUS-1003', engine: 'orkes', stage: 'disputes',
      createdAt: t - 2 * DAY, dueAt: t + 43 * DAY, reason: 'not_recognised', description: 'Never shopped here. Card was in my wallet.',
      txn: { id: 'TXN-77402', date: t - 3 * DAY, merchant: 'GLX*GAMESTORE', amount: 89.99 } });
    ev(c, 2, 'created', 'Dispute lodged in the customer portal', 'customer');
    ev(c, 2, 'engine', 'Orkes workflow started (card_dispute v1)');
    ev(c, 2, 'route', 'Unauthorised — no voucher needed → Disputes – investigation');

    c = mk({ id: 'DSP30003', type: 'dispute', customerId: 'CUS-1004', engine: 'temporal', stage: 'chargeback',
      createdAt: t - 12 * DAY, dueAt: t + 33 * DAY, reason: 'goods_not_received', description: 'Sofa was due 3 weeks ago, merchant not answering.',
      txn: { id: 'TXN-76990', date: t - 30 * DAY, merchant: 'Loft Living Furniture', amount: 1240 }, assignee: 'Sam Patel' });
    c.voucher = { source: 'email', docType: 'Order confirmation', merchant: 'Loft Living Furniture', date: t - 30 * DAY, amount: 1240, ref: 'LL-20931', note: 'Delivery promised within 10 days', deliveryDue: t - 20 * DAY };
    c.compare = compare(c);
    ev(c, 12, 'created', 'Dispute lodged in the customer portal', 'customer');
    ev(c, 12, 'engine', 'Temporal workflow started (dispute-DSP30003)');
    ev(c, 11, 'email', 'Email received at case+DSP30003@disputes.askmybank.ai');
    ev(c, 11, 'engine', 'Signal voucher_received sent to workflow');
    ev(c, 11, 'ai', 'Box AI Extract: merchant, date, amount, promised delivery');
    ev(c, 11, 'route', 'Evidence supports the claim, above $250 → Chargeback');
    ev(c, 5, 'decision', 'Chargeback raised with the card scheme', 'Sam Patel');

    c = mk({ id: 'DSP30004', type: 'dispute', customerId: 'CUS-1005', engine: 'orkes', stage: 'waiting', waitingFor: 'voucher',
      createdAt: t - 4 * DAY, dueAt: t + 41 * DAY, timerAt: t + 6 * DAY, reason: 'subscription', description: 'Cancelled in March, still being charged.',
      txn: { id: 'TXN-77380', date: t - 5 * DAY, merchant: 'Urban Fitness', amount: 64 } });
    ev(c, 4, 'created', 'Dispute lodged in the customer portal', 'customer');
    ev(c, 4, 'engine', 'Orkes workflow started (card_dispute v1)');
    ev(c, 4, 'timer', `Waiting for voucher by email (up to ${VOUCHER_WAIT_DAYS} days)`);

    c = mk({ id: 'DSP30005', type: 'dispute', customerId: 'CUS-1002', engine: 'temporal', stage: 'approvals',
      createdAt: t - 9 * DAY, dueAt: t + 36 * DAY, reason: 'charged_twice', description: 'Hotel charged the deposit twice.',
      txn: { id: 'TXN-77101', date: t - 11 * DAY, merchant: 'Coastal Hotels', amount: 412 }, assignee: null });
    c.voucher = { source: 'upload', docType: 'Hotel folio', merchant: 'Coastal Hotels', date: t - 11 * DAY, amount: 412, ref: 'F-88310', note: 'One deposit of $412 on the folio', count: 1 };
    c.compare = compare(c);
    c.decision = { action: 'escalate', note: 'Supports claim but above auto-refund limit; refund $412?', by: 'Sam Patel' };
    ev(c, 9, 'created', 'Dispute lodged in the customer portal', 'customer');
    ev(c, 9, 'engine', 'Temporal workflow started (dispute-DSP30005)');
    ev(c, 9, 'ai', 'Box AI Extract: one deposit on the folio');
    ev(c, 9, 'route', 'Evidence supports the claim, above $250 → Disputes – investigation');
    ev(c, 1, 'decision', 'Escalated for approval: refund $412', 'Sam Patel');

    c = mk({ id: 'CMP30001', type: 'complaint', customerId: 'CUS-1003', engine: 'orkes', stage: 'complaints',
      createdAt: t - 3 * DAY, dueAt: t + 27 * DAY, product: 'Home loan', category: 'Fees and charges',
      description: 'Charged a break fee nobody told me about when I refinanced.', outcome: 'Refund the fee',
      triage: { category: 'Fees and charges', severity: 'Medium', vulnerable: false } });
    ev(c, 3, 'created', 'Complaint lodged in the customer portal', 'customer');
    ev(c, 3, 'engine', 'Orkes workflow started (complaint v1)');
    ev(c, 3, 'ai', 'AI triage: Fees and charges · Medium · no vulnerability indicators');
    ev(c, 3, 'notify', 'Acknowledgement sent to customer');

    c = mk({ id: 'CMP30002', type: 'complaint', customerId: 'CUS-1004', engine: 'temporal', stage: 'complaints',
      createdAt: t - 1 * DAY, dueAt: t + 29 * DAY, product: 'Credit card', category: 'Financial difficulty',
      description: 'I lost my job and asked for a payment pause, but the late fees keep coming.', outcome: 'Pause repayments and waive fees',
      triage: { category: 'Financial difficulty', severity: 'High', vulnerable: true } });
    ev(c, 1, 'created', 'Complaint lodged in the customer portal', 'customer');
    ev(c, 1, 'engine', 'Temporal workflow started (complaint-CMP30002)');
    ev(c, 1, 'ai', 'AI triage: Financial difficulty · High · possible vulnerability — prioritised');
    ev(c, 1, 'notify', 'Acknowledgement sent to customer');

    c = mk({ id: 'CMP30003', type: 'complaint', customerId: 'CUS-1005', engine: 'orkes', stage: 'resolved',
      createdAt: t - 20 * DAY, dueAt: t + 10 * DAY, product: 'Everyday account', category: 'Service',
      description: 'Waited 2 hours on the phone to report a lost card.', outcome: 'An apology',
      triage: { category: 'Service', severity: 'Low', vulnerable: false },
      decision: { action: 'resolved', note: 'Apology and $50 goodwill credit', by: 'Jordan Lee' } });
    ev(c, 20, 'created', 'Complaint lodged in the customer portal', 'customer');
    ev(c, 20, 'engine', 'Orkes workflow started (complaint v1)');
    ev(c, 14, 'decision', 'Response approved: apology and $50 goodwill credit', 'Jordan Lee');
    ev(c, 14, 'notify', 'Final response sent to customer');

    s.emails.push({ id: 'EML-901', receivedAt: t - 0.2 * DAY, from: 'p.nair@example.com', to: 'disputes@disputes.askmybank.ai',
      subject: 'Receipt for my hotel dispute', attachment: 'folio_scan.jpg', note: 'No case number in the address or subject' });
    return s;
  }

  // ── comparison rules (stand-in for Box AI Extract + rules step) ────────────
  function compare(c) {
    const v = c.voucher, x = c.txn, checks = [];
    const sameMerchant = v.merchant.toLowerCase() === x.merchant.toLowerCase();
    checks.push({ label: 'Merchant', txn: x.merchant, voucher: v.merchant, ok: sameMerchant });
    let supports = false, why = '';
    switch (c.reason) {
      case 'wrong_amount':
        supports = v.amount < x.amount;
        checks.push({ label: 'Amount', txn: money(x.amount), voucher: money(v.amount), ok: supports,
          note: supports ? 'Voucher shows a lower agreed amount' : 'Voucher agrees with the amount charged' });
        why = supports ? `Overcharged by ${money(x.amount - v.amount)}` : 'Voucher matches the amount charged';
        break;
      case 'charged_twice':
        supports = (v.count || 1) === 1;
        checks.push({ label: 'Purchases on voucher', txn: '2 charges', voucher: `${v.count || 1} purchase${(v.count || 1) > 1 ? 's' : ''}`, ok: supports });
        why = supports ? 'Voucher shows one purchase, card shows two' : 'Voucher shows two separate purchases';
        break;
      case 'goods_not_received':
        supports = !!v.deliveryDue && v.deliveryDue < Date.now() && !v.delivered;
        checks.push({ label: 'Delivery', txn: 'Paid ' + date(x.date), voucher: v.delivered ? 'Signed for ' + date(v.delivered) : 'Due ' + date(v.deliveryDue), ok: supports });
        why = supports ? 'Promised delivery date has passed' : 'Merchant shows the goods as delivered';
        break;
      case 'subscription':
        supports = !!v.cancelledOn && v.cancelledOn < x.date;
        checks.push({ label: 'Cancellation', txn: 'Charged ' + date(x.date), voucher: 'Cancelled ' + date(v.cancelledOn), ok: supports });
        why = supports ? 'Cancelled before the charge' : 'Cancelled after the charge';
        break;
      default:
        why = 'No voucher needed';
    }
    supports = supports && sameMerchant;
    return { supports, why, checks };
  }

  // sample vouchers the customer can attach in the demo
  function sampleVoucher(reason, txn, consistent) {
    const base = { merchant: txn.merchant, date: txn.date, ref: 'R-' + txn.id.slice(-5) };
    switch (reason) {
      case 'wrong_amount':
        return Object.assign(base, { docType: 'Receipt', amount: consistent ? round(txn.amount * 0.7) : txn.amount, note: consistent ? 'Agreed price on receipt' : 'Receipt total matches the charge' });
      case 'charged_twice':
        return Object.assign(base, { docType: 'Receipt', amount: txn.amount, count: consistent ? 1 : 2, note: consistent ? 'Single purchase on receipt' : 'Two purchases on receipt' });
      case 'goods_not_received':
        return Object.assign(base, { docType: 'Order confirmation', amount: txn.amount, deliveryDue: txn.date + 2 * DAY, delivered: consistent ? null : txn.date + 3 * DAY, note: consistent ? 'Delivery promised within 2 days' : 'Courier shows signed for' });
      case 'subscription':
        return Object.assign(base, { docType: 'Cancellation email', amount: txn.amount, cancelledOn: consistent ? txn.date - 20 * DAY : txn.date + 1 * DAY, note: consistent ? 'Membership cancelled' : 'Cancellation confirmed' });
    }
    return null;
  }

  // ── helpers ────────────────────────────────────────────────────────────────
  function round(n) { return Math.round(n * 100) / 100; }
  function money(n) { return '$' + Number(n).toLocaleString('en-AU', { minimumFractionDigits: 2, maximumFractionDigits: 2 }); }
  function date(ms) { return ms ? new Date(ms).toLocaleDateString('en-AU', { day: 'numeric', month: 'short' }) : '—'; }
  function nextId(s, p) { s.seq[p] += 1; return p + s.seq[p]; }
  function log(s, c, kind, text, actor) { c.events.push({ t: now(s), kind, text, actor: actor || 'system' }); }
  function engineSignal(c, name) { return ENGINES[c.engine].signal(name); }
  function find(s, id) { return s.cases.find(c => c.id === id); }

  function route(s, c) {
    const amt = c.txn.amount;
    c.compare = compare(c);
    log(s, c, 'ai', `Box AI Extract (${c.voucher.docType.toLowerCase()}): merchant, date, amount${c.reason === 'goods_not_received' ? ', delivery' : ''}`);
    if (c.compare.supports && amt <= AUTO_REFUND_LIMIT) {
      c.stage = 'resolved';
      c.decision = { action: 'refund', note: `Auto-resolved: ${c.compare.why}. Refund ${money(refundAmount(c))}`, by: 'workflow' };
      log(s, c, 'route', `Evidence supports the claim, ${money(amt)} ≤ $${AUTO_REFUND_LIMIT} → auto-resolved, refund ${money(refundAmount(c))}`);
      log(s, c, 'notify', 'Outcome sent to customer');
    } else if (c.compare.supports && c.reason === 'goods_not_received') {
      c.stage = 'chargeback';
      log(s, c, 'route', `Evidence supports the claim → Chargeback`);
    } else if (c.compare.supports) {
      c.stage = 'disputes';
      log(s, c, 'route', `Evidence supports the claim, above $${AUTO_REFUND_LIMIT} → Disputes – investigation`);
    } else {
      c.stage = 'disputes';
      log(s, c, 'route', `Evidence doesn’t support the claim (${c.compare.why.toLowerCase()}) → Disputes – investigation`);
    }
  }

  function refundAmount(c) {
    if (c.reason === 'wrong_amount' && c.voucher) return round(c.txn.amount - c.voucher.amount);
    return c.txn.amount;
  }

  // ── public API ─────────────────────────────────────────────────────────────
  const api = {
    ENGINES, CUSTOMERS, REASONS, QUEUES, AUTO_REFUND_LIMIT, VOUCHER_WAIT_DAYS,
    money, date, find: id => find(state(), id),
    now: () => now(state()),
    get: state,
    reset() { save(seed()); },
    transactions(customerId) { return (state().transactions[customerId] || []); },

    customerStatus(c) {
      return ({
        waiting: c.waitingFor === 'voucher' ? 'We need your receipt' : 'We need more information',
        resolved: 'Resolved', declined: 'Closed – not upheld',
      })[c.stage] || 'Under review';
    },

    replyAddress(c) { return `case+${c.id}@disputes.askmybank.ai`; },

    lodgeDispute({ customerId, txnId, reason, description, evidence }) {
      const s = state();
      const txn = s.transactions[customerId].find(x => x.id === txnId);
      const c = {
        id: nextId(s, 'DSP'), type: 'dispute', customerId, engine: s.settings.defaultEngine,
        stage: 'disputes', createdAt: now(s), dueAt: now(s) + DISPUTE_RESOLVE_DAYS * DAY,
        reason, description, txn: Object.assign({}, txn), events: [], assignee: null, decision: null, voucher: null, compare: null,
      };
      s.cases.push(c);
      log(s, c, 'created', 'Dispute lodged in the customer portal', 'customer');
      log(s, c, 'engine', c.engine === 'temporal' ? `Temporal workflow started (dispute-${c.id})` : 'Orkes workflow started (card_dispute v1)');
      log(s, c, 'notify', 'Acknowledgement sent to customer');
      if (!REASONS[reason].needsVoucher) {
        log(s, c, 'route', 'Unauthorised — no voucher needed → Disputes – investigation');
      } else if (evidence === 'email') {
        c.stage = 'waiting'; c.waitingFor = 'voucher'; c.timerAt = now(s) + VOUCHER_WAIT_DAYS * DAY;
        log(s, c, 'timer', `Waiting for voucher by email (up to ${VOUCHER_WAIT_DAYS} days)`);
      } else {
        c.voucher = Object.assign({ source: 'upload' }, sampleVoucher(reason, txn, evidence === 'consistent'));
        log(s, c, 'voucher', `Voucher uploaded → Box /Disputes/${c.id}/${c.voucher.docType.toLowerCase().replace(/ /g, '-')}.pdf`);
        route(s, c);
      }
      save(s);
      return c;
    },

    // customer emails a voucher to the case address (or staff link an unmatched email)
    voucherByEmail(caseId, consistent, viaTriage) {
      const s = state(), c = find(s, caseId);
      if (!c || c.type !== 'dispute') return;
      c.voucher = Object.assign({ source: 'email' }, sampleVoucher(c.reason, c.txn, consistent));
      log(s, c, 'email', viaTriage ? 'Unmatched email linked to this case by operations' : `Email received at ${api.replyAddress(c)}`, viaTriage ? 'Sam Patel' : 'customer');
      log(s, c, 'voucher', `Attachment stored → Box /Disputes/${c.id}/email-voucher.pdf`);
      const atWait = c.stage === 'waiting';
      log(s, c, 'engine', atWait ? engineSignal(c, 'voucher_received')
        : (c.engine === 'orkes' ? 'Event saved to case_events — flow picks it up at its next wait step' : 'Signal voucher_received sent (buffered by Temporal)'));
      c.waitingFor = null; c.timerAt = null;
      route(s, c);
      save(s);
    },

    lodgeComplaint({ customerId, product, category, description, outcome, contact }) {
      const s = state();
      const text = (description + ' ' + outcome).toLowerCase();
      const vulnerable = /(hardship|lost my job|unwell|illness|bereave|passed away|deceased|domestic|scam|vulnerable|carer|disab)/.test(text);
      const high = vulnerable || /(fraud|stolen|discriminat|ombudsman|afca)/.test(text);
      const c = {
        id: nextId(s, 'CMP'), type: 'complaint', customerId, engine: s.settings.defaultEngine,
        stage: 'complaints', createdAt: now(s), dueAt: now(s) + COMPLAINT_RESOLVE_DAYS * DAY,
        product, category, description, outcome, contact, events: [], assignee: null, decision: null,
        triage: { category, severity: high ? 'High' : (category === 'Service' ? 'Low' : 'Medium'), vulnerable },
      };
      s.cases.push(c);
      log(s, c, 'created', 'Complaint lodged in the customer portal', 'customer');
      log(s, c, 'engine', c.engine === 'temporal' ? `Temporal workflow started (complaint-${c.id})` : 'Orkes workflow started (complaint v1)');
      log(s, c, 'ai', `AI triage: ${c.triage.category} · ${c.triage.severity}${vulnerable ? ' · possible vulnerability — prioritised' : ' · no vulnerability indicators'}`);
      log(s, c, 'notify', 'Acknowledgement sent to customer');
      save(s);
      return c;
    },

    customerReply(caseId, text) {
      const s = state(), c = find(s, caseId);
      if (!c || c.stage !== 'waiting') return;
      log(s, c, 'reply', 'Customer replied: ' + text, 'customer');
      log(s, c, 'engine', engineSignal(c, 'customer_replied'));
      c.stage = c.returnTo || (c.type === 'complaint' ? 'complaints' : 'disputes');
      c.waitingFor = null; c.returnTo = null;
      save(s);
    },

    claim(caseId, who) {
      const s = state(), c = find(s, caseId);
      if (!c) return;
      c.assignee = who;
      log(s, c, 'assign', `Claimed by ${who}`, who);
      save(s);
    },

    nextTask(queue, who) {
      const s = state();
      const c = s.cases.filter(x => x.stage === queue && !x.assignee).sort((a, b) => a.createdAt - b.createdAt)[0];
      if (c) { c.assignee = who; log(s, c, 'assign', `Assigned by Get next task to ${who}`, who); save(s); }
      return c || null;
    },

    // staff decision → the engine moves the case on (the work queue proxy)
    decide(caseId, action, note, who) {
      const s = state(), c = find(s, caseId);
      if (!c) return;
      const from = c.stage;
      const text = {
        refund: `Refund approved: ${money(c.txn ? refundAmount(c) : 0)}`,
        decline: 'Dispute declined',
        request_info: 'More information requested from customer',
        chargeback: 'Chargeback raised with the card scheme',
        escalate: 'Escalated to team lead for approval',
        chargeback_won: 'Chargeback won — customer refunded',
        chargeback_lost: 'Chargeback lost — dispute declined',
        send_for_approval: 'Response drafted and sent for approval',
        approve: c.type === 'complaint' ? 'Response approved and sent to customer' : 'Approved',
        send_back: 'Sent back to the investigator',
      }[action];
      log(s, c, 'decision', text + (note ? ` — “${note}”` : ''), who);
      log(s, c, 'engine', engineSignal(c, c.engine === 'temporal' ? 'investigator_decision' : 'human_review'));
      switch (action) {
        case 'refund': case 'chargeback_won': c.stage = 'resolved'; break;
        case 'decline': case 'chargeback_lost': c.stage = 'declined'; break;
        case 'request_info': c.returnTo = from; c.stage = 'waiting'; c.waitingFor = 'info'; break;
        case 'chargeback': c.stage = 'chargeback'; break;
        case 'escalate': case 'send_for_approval': c.returnTo = from; c.stage = 'approvals'; c.assignee = null; break;
        case 'approve': c.stage = 'resolved'; break;
        case 'send_back': c.stage = c.returnTo || (c.type === 'complaint' ? 'complaints' : 'disputes'); c.returnTo = null; break;
      }
      c.decision = { action, note, by: who };
      if (['resolved', 'declined'].includes(c.stage)) log(s, c, 'notify', 'Outcome sent to customer');
      save(s);
    },

    linkEmail(emailId, caseId) {
      const s = state();
      s.emails = s.emails.filter(e => e.id !== emailId);
      save(s);
      api.voucherByEmail(caseId, true, true);
    },

    simulateUnmatchedEmail() {
      const s = state();
      s.emails.push({ id: 'EML-' + (++s.seq.TSK), receivedAt: now(s), from: 'customer@example.com', to: 'disputes@disputes.askmybank.ai',
        subject: 'Here is my receipt', attachment: 'receipt.pdf', note: 'No case number in the address or subject' });
      save(s);
    },

    setDefaultEngine(e) { const s = state(); s.settings.defaultEngine = e; save(s); },

    // fast-forward the demo clock and fire any timers that are due
    advance(days) {
      const s = state();
      s.clockOffsetDays = (s.clockOffsetDays || 0) + days;
      s.cases.forEach(c => {
        if (c.stage === 'waiting' && c.waitingFor === 'voucher' && c.timerAt && c.timerAt <= now(s)) {
          log(s, c, 'timer', `Voucher wait lapsed (${VOUCHER_WAIT_DAYS} days) → Disputes – investigation`);
          c.stage = 'disputes'; c.waitingFor = null; c.timerAt = null;
        }
      });
      save(s);
    },

    onChange(fn) { window.addEventListener('storage', e => { if (e.key === KEY) fn(); }); },
  };

  window.AMB = api;
})();

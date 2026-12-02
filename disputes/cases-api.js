/* AskMyBank — Disputes & Complaints API client (shared by the portal and the ops console).
 * Talks to the Box + Temporal stack. Cases are fictional demo data, reset nightly.
 */
(function () {
  const API = new URLSearchParams(location.search).get('api') || 'https://5kgrkt1kdk.execute-api.us-east-1.amazonaws.com';

  const REASONS = {
    not_recognised:     { label: "I don't recognise this transaction", short: 'Not recognised', needsVoucher: false },
    charged_twice:      { label: 'I was charged twice', short: 'Charged twice', needsVoucher: true },
    wrong_amount:       { label: 'I was charged the wrong amount', short: 'Wrong amount', needsVoucher: true },
    goods_not_received: { label: "I didn't receive the goods or service", short: 'Goods not received', needsVoucher: true },
    subscription:       { label: 'I cancelled this subscription', short: 'Cancelled subscription', needsVoucher: true },
  };

  const QUEUES = {
    triage:     { label: 'Unmatched email', hint: 'Emails we could not link to a case' },
    disputes:   { label: 'Disputes – investigation', hint: 'Evidence doesn’t settle it, or unauthorised' },
    chargeback: { label: 'Chargeback', hint: 'Raised with the merchant or card scheme' },
    complaints: { label: 'Complaints', hint: 'Investigate and draft a response' },
    approvals:  { label: 'Approvals', hint: 'Team lead sign-off' },
    waiting:    { label: 'Waiting on customer', hint: 'Paused until the customer replies or a timer fires' },
  };

  const ENGINES = { temporal: 'Temporal', orkes: 'Orkes' };

  async function call(method, path, body) {
    let r;
    try {
      r = await fetch(API + path, {
        method, headers: body ? { 'Content-Type': 'application/json' } : {},
        body: body ? JSON.stringify(body) : undefined,
      });
    } catch (e) {
      throw new Error('Couldn’t reach the demo service. Check your connection and try again.');
    }
    let data = null;
    try { data = await r.json(); } catch (e) {}
    if (!r.ok) {
      if (r.status === 429 || r.status === 503) throw new Error((data && data.detail) || 'The demo is busy right now — try again in a moment.');
      throw new Error((data && data.detail) || `Something went wrong (error ${r.status}).`);
    }
    return data;
  }

  const money = n => '$' + Number(n).toLocaleString('en-AU', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const date = s => s ? new Date(s * 1000).toLocaleDateString('en-AU', { day: 'numeric', month: 'short' }) : '—';
  const time = s => new Date(s * 1000).toLocaleString('en-AU', { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit' });
  // demo days: a case lodged in fast time counts a "day" as a minute
  const daysLeft = (c, now) => Math.ceil((c.due_at - now) / (c.day_seconds || 86400));
  const ageDays = (c, now) => Math.floor((now - c.created_at) / (c.day_seconds || 86400));

  function customerStatus(c) {
    if (c.stage === 'new') return 'Processing';
    if (c.stage === 'waiting') return c.waiting_for === 'voucher' ? 'We need your receipt' : 'We need more information';
    if (c.stage === 'resolved') return 'Resolved';
    if (c.stage === 'declined') return 'Closed – not upheld';
    return 'Under review';
  }

  // poll until the workflow has moved the case on (version changes or a predicate holds)
  async function waitForChange(fetchCase, fromVersion, done, timeoutMs = 20000) {
    const t0 = Date.now();
    let last = null;
    while (Date.now() - t0 < timeoutMs) {
      await new Promise(r => setTimeout(r, 900));
      try { last = await fetchCase(); } catch (e) { continue; }
      if (done ? done(last) : last.version !== fromVersion) return last;
    }
    return last;
  }

  const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));

  window.AMB = {
    API, REASONS, QUEUES, ENGINES, money, date, time, daysLeft, ageDays, customerStatus, waitForChange, esc,
    get: path => call('GET', path),
    post: (path, body) => call('POST', path, body || {}),
  };
})();

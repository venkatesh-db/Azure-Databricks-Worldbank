/* data.js: the PayFlow landing files used across Module 1. Generated in the browser from a fixed seed,
   so every participant sees the same rows, the same data-quality problems and the same answers. */
(function (root) {
  'use strict';

  function rng(seed) {
    return function () {
      seed |= 0; seed = (seed + 0x6D2B79F5) | 0;
      let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
  }
  const R = rng(2611);
  const pick = (a) => a[Math.floor(R() * a.length)];
  const pad = (n, w) => String(n).padStart(w, '0');

  // bank code, display name, failure probability, base processing time (ms)
  const BANKS = [
    ['SBIN', 'SBI', 0.19, 1450], ['HDFC', 'HDFC', 0.05, 820], ['ICIC', 'ICICI', 0.08, 910],
    ['UTIB', 'Axis', 0.105, 1010], ['KKBK', 'Kotak', 0.074, 960], ['YESB', 'Yes Bank', 0.176, 1380],
  ];
  const METHODS = ['UPI', 'UPI', 'UPI', 'CARD', 'CARD', 'NETBANKING', 'WALLET'];
  const FAIL_CODES = ['U30', '51', '91', '05', 'Z9'];
  const CITIES = [['Mumbai', 'MH'], ['Pune', 'MH'], ['Bengaluru', 'KA'], ['Chennai', 'TN'], ['Delhi', 'DL'],
    ['Hyderabad', 'TG'], ['Kolkata', 'WB'], ['Jaipur', 'RJ'], ['Ahmedabad', 'GJ'], ['Lucknow', 'UP']];
  const CATS = ['Grocery', 'Electronics', 'Travel', 'Fuel', 'Food delivery', 'Pharmacy', 'Utilities', 'Fashion'];
  const FIRST = ['Aarav', 'Diya', 'Kabir', 'Meera', 'Rohan', 'Ananya', 'Vikram', 'Isha', 'Arjun', 'Priya', 'Nikhil', 'Sneha',
    'Rahul', 'Kavya', 'Aditya', 'Neha', 'Sanjay', 'Pooja', 'Karan', 'Lakshmi'];
  const LAST = ['Sharma', 'Iyer', 'Reddy', 'Patel', 'Nair', 'Gupta', 'Das', 'Menon', 'Singh', 'Rao', 'Joshi', 'Khan'];
  const SHOPS = ['Fresh', 'Metro', 'City', 'Quick', 'Prime', 'Royal', 'Green', 'Smart'];

  /* ---------- payments.csv: 2,000 payments + 12 exact duplicates + 2 malformed lines ---------- */
  const header = 'txn_id,txn_ts,customer_id,merchant_id,bank_code,payment_method,amount,currency,status,response_code,processing_ms';
  const pay = [];
  for (let i = 1; i <= 2000; i++) {
    const [code, , pFail, base] = pick(BANKS);
    const r = R();
    const status = r < pFail ? 'FAILED' : r < pFail + 0.03 ? 'PENDING' : 'SUCCESS';
    // two daily peaks (late morning and evening), like real retail payments
    const hour = Math.max(0, Math.min(23, Math.round((R() < 0.5 ? 11 : 19) + (R() + R() + R() - 1.5) * 4)));
    const ts = `2026-11-24 ${pad(hour, 2)}:${pad(Math.floor(R() * 60), 2)}:${pad(Math.floor(R() * 60), 2)}`;
    const amount = (Math.round(Math.exp(4 + R() * 5.2) * 100) / 100).toFixed(2);
    pay.push({
      txn_id: 'TXN' + pad(100000 + i, 6), txn_ts: ts, customer_id: 'C' + pad(1 + Math.floor(R() * 300), 4),
      merchant_id: 'M' + pad(1 + Math.floor(R() * 40), 3), bank_code: code, payment_method: pick(METHODS),
      amount, currency: 'INR', status,
      response_code: status === 'SUCCESS' ? '00' : status === 'PENDING' ? 'U90' : pick(FAIL_CODES),
      processing_ms: String(Math.round(base * (0.4 + R() * 1.6))),
    });
  }
  // Planted data-quality problems (each one is a teaching moment)
  const take = (n, f) => { let k = 0; while (k < n) { const p = pay[Math.floor(R() * pay.length)]; if (!p._x) { p._x = 1; f(p); k++; } } };
  take(15, (p) => { p.amount = ''; });                                        // missing amount
  take(6, (p) => { p.amount = '-' + p.amount; });                              // negative amount
  take(8, (p) => { p.status = p.status === 'FAILED' ? 'failed' : 'Failed'; p.response_code = pick(FAIL_CODES); }); // inconsistent case
  take(5, (p) => { p.status = 'Success'; p.response_code = '00'; });
  take(3, (p) => { p.currency = 'XYZ'; });                                    // unsupported currency
  take(4, (p) => { p.currency = 'USD'; });
  take(10, (p) => { p.response_code = ''; });                                  // missing bank response code
  take(9, (p) => { p.processing_ms = ''; });
  const line = (p) => [p.txn_id, p.txn_ts, p.customer_id, p.merchant_id, p.bank_code, p.payment_method,
    p.amount, p.currency, p.status, p.response_code, p.processing_ms].join(',');
  const lines = pay.map(line);
  const dupSrc = pay.filter((p) => !p._x).slice(0, 400);
  for (let k = 0; k < 12; k++) lines.splice(300 + k * 140, 0, line(dupSrc[k * 30]));   // exact duplicate rows
  lines.splice(777, 0, 'TXN109991,2026-11-24 13:02:11,C0042');                         // malformed: 3 of 11 fields
  lines.splice(1555, 0, 'TXN109992,2026-11-24 18:40:05,C0107,M012,HDFC');               // malformed: 5 of 11 fields
  const paymentsCsv = header + '\n' + lines.join('\n') + '\n';

  /* ---------- bank_response_codes.csv ---------- */
  const codesCsv = ['response_code,description,category,retryable',
    '00,Approved,SUCCESS,false', 'U30,Debit failed at remitter bank,BANK,true', '51,Insufficient funds,CUSTOMER,false',
    '91,Issuer or switch inoperative,TECHNICAL,true', '05,Do not honour,BANK,false', 'Z9,Invalid UPI PIN,CUSTOMER,false',
    'U90,Pending at bank,TECHNICAL,true'].join('\n') + '\n';

  /* ---------- merchants.json: JSON Lines (one object per line) with a nested address ---------- */
  const merchants = [];
  for (let m = 1; m <= 40; m++) {
    const [city, state] = pick(CITIES);
    merchants.push(JSON.stringify({
      merchant_id: 'M' + pad(m, 3), name: `${pick(SHOPS)} ${pick(CATS)} ${city}`, category: pick(CATS),
      address: { city, state }, onboarded: `202${3 + Math.floor(R() * 3)}-${pad(1 + Math.floor(R() * 12), 2)}-${pad(1 + Math.floor(R() * 28), 2)}`,
      is_active: R() > 0.1, mdr_pct: Math.round((0.3 + R() * 1.7) * 100) / 100,
    }));
  }
  const merchantsJson = merchants.join('\n') + '\n';

  /* ---------- customers.json: one pretty-printed JSON array (needs multiLine) ---------- */
  const customers = [];
  for (let c = 1; c <= 300; c++) {
    const [city] = pick(CITIES);
    customers.push({
      customer_id: 'C' + pad(c, 4), name: `${pick(FIRST)} ${pick(LAST)}`, city,
      kyc_level: R() < 0.7 ? 'FULL' : R() < 0.8 ? 'MIN' : 'NONE',
      phone: '9' + pad(Math.floor(R() * 1e9), 9), signup_date: `202${2 + Math.floor(R() * 4)}-${pad(1 + Math.floor(R() * 12), 2)}-${pad(1 + Math.floor(R() * 28), 2)}`,
    });
  }
  const customersJson = JSON.stringify(customers, null, 2) + '\n';

  /* ---------- refunds.csv ---------- */
  const refunds = ['refund_id,txn_id,refund_ts,refund_amount,reason'];
  const success = pay.filter((p) => p.status === 'SUCCESS' && p.amount && !p.amount.startsWith('-'));
  const REASONS = ['Customer request', 'Duplicate charge', 'Item not delivered', 'Merchant cancelled'];
  for (let k = 1; k <= 120; k++) {
    const p = success[Math.floor(R() * success.length)];
    refunds.push(['RF' + pad(k, 5), p.txn_id, '2026-11-25 ' + pad(8 + Math.floor(R() * 12), 2) + ':' + pad(Math.floor(R() * 60), 2) + ':00',
      (Math.round(Number(p.amount) * (R() < 0.7 ? 1 : 0.5) * 100) / 100).toFixed(2), pick(REASONS)].join(','));
  }
  const refundsCsv = refunds.join('\n') + '\n';

  const BASE = '/Volumes/dbw_payflow_lab/landing/raw';
  const mt = 1795480800000; // 24 Nov 2026, 06:00 IST: when the files landed
  root.PAYFLOW = {
    BASE,
    BANKS: BANKS.map(([code, name]) => ({ code, name })),
    files: {
      [BASE + '/payments.csv']: { text: paymentsCsv, mtime: mt },
      [BASE + '/bank_response_codes.csv']: { text: codesCsv, mtime: mt + 60000 },
      [BASE + '/merchants.json']: { text: merchantsJson, mtime: mt + 120000 },
      [BASE + '/customers.json']: { text: customersJson, mtime: mt + 180000 },
      [BASE + '/refunds.csv']: { text: refundsCsv, mtime: mt + 86400000 },
    },
  };
})(typeof window !== 'undefined' ? window : globalThis);

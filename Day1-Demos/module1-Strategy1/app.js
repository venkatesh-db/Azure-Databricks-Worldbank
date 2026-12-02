/* app.js: journey rail, hash routing and progress for the seven experiences. */
(function () {
  'use strict';
  const steps = M1.steps.slice().sort((a, b) => a.n - b.n);
  const rail = document.getElementById('rail');
  let current = null;

  rail.innerHTML = steps.map((s) => `<button class="step" role="tab" id="tab-${s.key}" data-k="${s.key}" aria-controls="p-${s.key}" aria-selected="false"><span class="dot"></span><span class="n">0${s.n}</span><span class="t">${s.title}</span><span class="d">${s.sub}</span></button>`).join('');
  rail.querySelectorAll('.step').forEach((b) => b.addEventListener('click', () => open(b.dataset.k)));

  function open(key) {
    const s = steps.find((x) => x.key === key) || steps[0];
    if (current && current !== s && current.onHide) current.onHide();
    current = s;
    steps.forEach((x) => {
      document.getElementById('p-' + x.key).hidden = x !== s;
      document.getElementById('tab-' + x.key).setAttribute('aria-selected', String(x === s));
    });
    if (s.onShow) s.onShow();
    M1.markSeen(s.key);
    try { if (location.hash.slice(1) !== s.key) history.replaceState(null, '', '#' + s.key); } catch (e) { /* hash is optional */ }
  }
  M1.open = (key) => { open(key); window.scrollTo({ top: 0, behavior: 'smooth' }); };

  function progress() {
    steps.forEach((s) => {
      const b = document.getElementById('tab-' + s.key);
      b.classList.toggle('seen', M1.seen.has(s.key));
      b.classList.toggle('done', M1.done.has(s.key));
    });
    const d = M1.done.size;
    document.getElementById('meterText').textContent = `${M1.seen.size} of 7 explored · ${d} complete`;
    document.getElementById('meterBar').style.width = Math.round((d / steps.length) * 100) + '%';
    if (d === steps.length) M1.toast('Module 1 complete. Next: Module 2, data ingestion and Bronze.');
  }
  M1.onChange(progress);

  // Build every experience up front so links between them always work
  steps.forEach((s) => { try { s.init(); } catch (e) { console.error('Could not start ' + s.key, e); } });
  window.addEventListener('hashchange', () => { const k = location.hash.slice(1); if (steps.some((s) => s.key === k) && (!current || current.key !== k)) open(k); });
  open(location.hash.slice(1) || 'tool');
  progress();
})();

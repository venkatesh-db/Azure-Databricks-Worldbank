/* core.js: shared helpers for the seven experiences (registry, missions, toast). */
window.M1 = (function () {
  'use strict';
  const esc = window.NB.esc;
  const steps = [];
  const listeners = [];
  const done = new Set();
  const seen = new Set();
  let tt;
  function toast(msg) {
    const t = document.getElementById('toast');
    t.textContent = msg; t.classList.add('on');
    clearTimeout(tt); tt = setTimeout(() => t.classList.remove('on'), 2600);
  }
  function changed() { listeners.forEach((f) => f()); }
  function reg(key, def) { steps.push(Object.assign({ key }, def)); }
  function markDone(key) { if (!done.has(key)) { done.add(key); changed(); } }
  function markSeen(key) { if (!seen.has(key)) { seen.add(key); changed(); } }

  /* A mission list that ticks itself. list: [{id, title, text, hint?, show?()}] */
  function Missions(host, scoreEl, stepKey, list, opts = {}) {
    const state = {};
    const render = () => {
      const firstOpen = list.find((m) => !state[m.id]);
      host.innerHTML = list.map((m, k) => `
        <div class="mission ${state[m.id] ? 'done' : ''} ${firstOpen === m ? 'active' : ''}" data-id="${m.id}">
          <span class="tick">${state[m.id] ? '✓' : k + 1}</span>
          <div><b>${m.title}</b><p>${m.text}</p>
            ${state[m.id] && state[m.id] !== true ? `<div class="got">${esc(state[m.id])}</div>` : ''}
            ${!state[m.id] && (m.hint || m.show || m.code) ? `<div class="acts">
              ${m.hint ? '<button class="btn quiet" data-hint>Hint</button>' : ''}
              ${m.show ? '<button class="btn quiet" data-show>Show me</button>' : ''}
              ${m.code ? '<button class="btn quiet" data-code>Insert code</button>' : ''}</div><p class="hint" hidden>${m.hint || ''}</p>` : ''}
          </div></div>`).join('');
      const n = list.filter((m) => state[m.id]).length;
      scoreEl.textContent = `${n} / ${list.length}`;
      host.querySelectorAll('.mission').forEach((el) => {
        const m = list.find((x) => x.id === el.dataset.id);
        const h = el.querySelector('[data-hint]'); if (h) h.addEventListener('click', () => { el.querySelector('.hint').hidden = false; h.remove(); });
        const s = el.querySelector('[data-show]'); if (s) s.addEventListener('click', () => m.show());
        const c = el.querySelector('[data-code]'); if (c) c.addEventListener('click', () => opts.insert && opts.insert(m.code));
      });
    };
    render();
    return {
      complete(id, got) {
        if (state[id]) return;
        state[id] = got || true;
        render();
        const m = list.find((x) => x.id === id);
        if (list.every((x) => state[x.id])) { markDone(stepKey); toast('All missions complete. Well done!'); }
        else if (m) toast('Mission complete: ' + m.title);
      },
      isDone: (id) => !!state[id],
    };
  }
  return { esc, steps, reg, toast, markDone, markSeen, done, seen, onChange: (f) => listeners.push(f), Missions };
})();

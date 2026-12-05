(function () {
  const channel = 'lobby';
  const $ = (id) => document.getElementById(id);
  const fmt = (n) => n.toLocaleString();

  // ---- Helpers ----

  function hue(s) {
    let h = 0;
    for (let i = 0; i < s.length; i++) h = (h * 31 + s.charCodeAt(i)) >>> 0;
    return h % 360;
  }

  function flag(cc) {
    if (!cc || cc.length !== 2) return '';
    return String.fromCodePoint(...[...cc.toUpperCase()].map((c) => 127397 + c.charCodeAt(0)));
  }

  function ago(ms) {
    const s = Math.max(0, Math.floor((Date.now() - ms) / 1000));
    if (s < 60) return s + 's';
    const m = Math.floor(s / 60);
    if (m < 60) return m + 'm';
    return Math.floor(m / 60) + 'h ' + (m % 60) + 'm';
  }

  function initials(name) {
    const parts = name.split(' ');
    return (parts[0][0] + (parts.length > 1 ? parts[parts.length - 1][0] : '')).toUpperCase();
  }

  // conn_info as the backend returns it (an object), or as it comes in a
  // join/leave (connInfo, already parsed by the SDK).
  function person(client, user, info) {
    info = info || {};
    return { client, user, name: info.name || user, country: info.country || '', since: info.since || 0 };
  }

  async function fetchPage(cursor, limit, order) {
    const q = new URLSearchParams({ limit: String(limit) });
    if (cursor) q.set('cursor', cursor);
    if (order) q.set('order', order);
    const started = performance.now();
    const resp = await fetch('/api/presence?' + q);
    if (!resp.ok) throw new Error(await resp.text());
    const page = await resp.json();
    page.rttMs = performance.now() - started;
    return page;
  }

  // ---- Controls: kept in localStorage across reloads ----

  const storageKey = 'presence_massive.controls';
  const controls = ['order', 'pageSize', 'scanOrder', 'scanLimit'];
  try {
    const saved = JSON.parse(localStorage.getItem(storageKey) || '{}');
    for (const id of controls) {
      const select = $(id);
      // Only a value the select still offers.
      if ([...select.options].some((o) => o.value === saved[id])) select.value = saved[id];
    }
  } catch (e) { /* storage unavailable or corrupt: defaults */ }
  for (const id of controls) {
    $(id).addEventListener('change', () => {
      try {
        localStorage.setItem(storageKey, JSON.stringify(Object.fromEntries(controls.map((c) => [c, $(c).value]))));
      } catch (e) { /* storage unavailable */ }
    });
  }

  // ---- Stats ----

  let lastStats = null;
  async function refreshStats() {
    try {
      const resp = await fetch('/api/presence_stats');
      lastStats = await resp.json();
      $('numClients').textContent = fmt(lastStats.num_clients);
      $('numUsers').textContent = fmt(lastStats.num_users);
    } catch (e) { /* server restarting */ }
  }
  refreshStats();
  setInterval(refreshStats, 1000);

  // ---- Directory: one page at a time ----

  let cursor = '';
  let pageNo = 0;
  let seenTotal = 0;
  let loading = false;

  function el(tag, cls, text) {
    const e = document.createElement(tag);
    e.className = cls;
    if (text !== undefined) e.textContent = text;
    return e;
  }

  function renderCards(entries) {
    const frag = document.createDocumentFragment();
    entries
      .map((e) => Object.assign(person(e.client, e.user, e.conn_info), { joinedAt: e.joined_at || 0 }))
      .forEach((p) => {
        const card = el('div', 'card');
        const avatar = el('div', 'avatar', initials(p.name));
        avatar.style.background = `hsl(${hue(p.user)} 70% 70%)`;
        const who = el('div', 'who');
        who.append(
          el('div', 'name', `${flag(p.country)} ${p.name}`),
          // Ordered reads give the join time kept by presence; otherwise
          // the farm's "since" in conn_info.
          el('div', 'meta', `${p.user} · ${p.client}` +
            (p.joinedAt ? ` · joined ${ago(p.joinedAt)} ago` : p.since ? ` · online ${ago(p.since)}` : '')),
        );
        card.append(avatar, who);
        frag.appendChild(card);
      });
    $('cards').replaceChildren(frag);
  }

  async function loadPage(fromStart) {
    if (loading) return;
    if (fromStart) { cursor = ''; pageNo = 0; seenTotal = 0; }
    loading = true;
    $('next').disabled = true;
    try {
      const limit = +$('pageSize').value;
      const order = $('order').value;
      // A page may be empty and still have a cursor: an ordered read
      // examines a bounded number of members per call, and members without a
      // presence entry are skipped. Keep reading until entries come or the
      // cursor ends.
      let page = await fetchPage(cursor, limit, order);
      for (let i = 0; i < 100 && !page.entries.length && page.next_cursor; i++) {
        const next = await fetchPage(page.next_cursor, limit, order);
        next.read_ms += page.read_ms;
        page = next;
      }
      pageNo++;
      seenTotal += page.entries.length;
      cursor = page.next_cursor;
      const started = performance.now();
      renderCards(page.entries);
      const renderMs = performance.now() - started;
      // The cursor only moves forward (no jumping to a page), so the number
      // of pages is an estimate from the presence stats.
      const total = lastStats ? lastStats.num_clients : 0;
      const pagesAbout = total ? Math.max(pageNo, Math.ceil(total / Math.max(1, seenTotal / pageNo))) : 0;
      $('pageMeta').innerHTML =
        `Page <b>${pageNo}</b>` + (pagesAbout && cursor ? ` of about <b>${fmt(pagesAbout)}</b>` : '') + ` · ` +
        `<b>${fmt(page.entries.length)}</b> entries` + (order ? '' : ` (limit ${fmt(limit)} is a hint)`) + ` · ` +
        `seen <b>${fmt(seenTotal)}</b>` + (total ? ` of ${fmt(total)}` : '') + ` · ` +
        `read <b>${page.read_ms.toFixed(1)} ms</b>, rendered in ${Math.round(renderMs)} ms · ` +
        (cursor ? `next cursor <code>${cursor}</code>` : '<b>last page</b>');
    } catch (e) {
      $('pageMeta').textContent = 'Error: ' + e.message;
    } finally {
      loading = false;
      $('next').disabled = !cursor && pageNo > 0;
    }
  }

  $('first').addEventListener('click', () => loadPage(true));
  $('next').addEventListener('click', () => loadPage(false));
  $('pageSize').addEventListener('change', () => loadPage(true));
  // A cursor belongs to the order it was read in: start over.
  $('order').addEventListener('change', () => loadPage(true));
  loadPage(true);

  // ---- Full scan: all pages until the cursor is empty ----

  const chart = $('scanChart');
  const chartCtx = chart.getContext('2d');
  let scanning = false;
  let scanJoins = 0, scanLeaves = 0;

  function drawChart(times) {
    const w = chart.width = chart.clientWidth * devicePixelRatio;
    const h = chart.height = 70 * devicePixelRatio;
    chartCtx.clearRect(0, 0, w, h);
    if (!times.length) return;
    const max = Math.max(...times, 1);
    const bw = w / times.length;
    chartCtx.fillStyle = '#4f8cff';
    times.forEach((t, i) => {
      const bh = Math.max(1, (t / max) * (h - 4));
      chartCtx.fillRect(i * bw, h - bh, Math.max(1, bw - (bw > 3 ? 1 : 0)), bh);
    });
  }

  async function scan() {
    if (scanning) { scanning = false; return; }
    scanning = true;
    $('scan').textContent = 'Stop';
    $('scanSummary').textContent = '';
    const limit = +$('scanLimit').value;
    const order = $('scanOrder').value;
    const seen = new Set();
    let outOfOrder = 0, lastJoined = 0;
    const times = [];
    let pages = 0, entries = 0, next = '';
    scanJoins = 0; scanLeaves = 0;
    const expected = lastStats ? lastStats.num_clients : 0;
    const started = performance.now();

    const update = () => {
      const elapsed = performance.now() - started;
      $('scanPages').textContent = fmt(pages);
      $('scanEntries').textContent = fmt(entries);
      $('scanUnique').textContent = fmt(seen.size);
      $('scanDups').textContent = fmt(entries - seen.size);
      $('scanElapsed').textContent = elapsed < 1000 ? Math.round(elapsed) + ' ms' : (elapsed / 1000).toFixed(2) + ' s';
      $('scanRate').textContent = fmt(Math.round(entries / Math.max(elapsed, 1) * 1000));
      if (expected) $('scanBar').style.width = Math.min(100, seen.size / expected * 100).toFixed(1) + '%';
      drawChart(times);
    };

    try {
      do {
        const page = await fetchPage(next, limit, order);
        pages++;
        entries += page.entries.length;
        for (const e of page.entries) {
          seen.add(e.client);
          if (order) {
            if (e.joined_at < lastJoined) outOfOrder++;
            lastJoined = e.joined_at;
          }
        }
        times.push(page.read_ms);
        next = page.next_cursor;
        if (pages % 5 === 0 || !next) update();
      } while (next && scanning);
      update();
      const done = !next;
      $('scanBar').style.width = done ? '100%' : $('scanBar').style.width;
      $('scanSummary').innerHTML = done
        ? `Read <b>${fmt(seen.size)}</b> members in <b>${fmt(pages)}</b> pages. ` +
          (order
            ? `${fmt(entries - seen.size)} duplicates and ${fmt(outOfOrder)} out of order (ordered pages are exact). `
            : `${fmt(entries - seen.size)} duplicates (pages work like Redis SCAN: deduplicate by client ID). `) +
          `${fmt(scanJoins)} joined and ${fmt(scanLeaves)} left during the read, so they may or may not be in it.`
        : 'Stopped.';
    } catch (e) {
      $('scanSummary').textContent = 'Error: ' + e.message;
    } finally {
      scanning = false;
      $('scan').textContent = 'Read all';
    }
  }
  $('scan').addEventListener('click', scan);
  drawChart([]);

  // ---- Live joins and leaves ----

  let joins = 0, leaves = 0;
  setInterval(() => {
    $('joinRate').textContent = fmt(joins);
    $('leaveRate').textContent = fmt(leaves);
    joins = 0; leaves = 0;
  }, 1000);

  const feed = $('feed');
  function addFeed(kind, info) {
    const p = person(info.client, info.user, info.connInfo);
    const li = document.createElement('li');
    li.innerHTML = `<span class="kind ${kind}">${kind.toUpperCase()}</span><span class="who"></span><span class="meta"></span>`;
    li.querySelector('.who').textContent = `${flag(p.country)} ${p.name}`;
    li.querySelector('.meta').textContent = p.client;
    feed.insertBefore(li, feed.firstChild);
    while (feed.children.length > 9) feed.removeChild(feed.lastChild);
  }

  const centrifuge = new Centrifuge('ws://' + location.host + '/connection/websocket');
  centrifuge.on('connecting', () => { $('statusText').textContent = 'Connecting…'; $('status').classList.remove('connected'); });
  centrifuge.on('connected', () => { $('statusText').textContent = 'Live'; $('status').classList.add('connected'); });
  centrifuge.on('disconnected', () => { $('statusText').textContent = 'Disconnected'; $('status').classList.remove('connected'); });

  const sub = centrifuge.newSubscription(channel);
  sub.on('join', (ctx) => {
    joins++;
    if (scanning) scanJoins++;
    addFeed('join', ctx.info);
  });
  sub.on('leave', (ctx) => {
    leaves++;
    if (scanning) scanLeaves++;
    addFeed('leave', ctx.info);
  });
  sub.subscribe();
  centrifuge.connect();
})();

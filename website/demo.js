(function () {
  "use strict";
  const $ = (id) => document.getElementById(id);
  const esc = (s) => String(s).replace(/&/g, "&amp;").replace(/</g, "&lt;");
  const SECRET = "demo-secret";
  const SHA = "4f2a9c1e7b3d5f80a6c2e4b19d7f3a5c8e0b2d64";
  // Rolls checks up the way rouse does: the worst state wins.
  const roll = (checks) => ["failure", "action_required", "pending", "success"].find((s) => Object.values(checks).includes(s)) || "none";
  const pr = (f, over) => { const n = { ...f, ...over }; return { ...n, checks_state: roll(n.checks) }; };

  const scenarios = {
    pr: {
      tab: "Pull request", target: "agent", subject: "github.pr:acme/service#482", watchId: "w_6bb497681d9780c392e64f1d1bb07b49",
      cmd: "rouse watch pr acme/service#482 --target agent --once-done",
      policy: { noisy: ["comments"], quiet: ["checks"], maxNoisyWakes: 3, complete: { field: "state", in: ["merged", "closed"] } },
      start: { checks: { lint: "pending", test: "pending" }, checks_state: "pending", comments: [], head_sha: SHA, mergeable_state: "clean", reviews: {}, state: "open" },
      acts: [
        ["Tests fail", (f) => pr(f, { checks: { ...f.checks, test: "failure" } })],
        ["Lint passes", (f) => pr(f, { checks: { ...f.checks, lint: "success" } })],
        ["New comment", (f) => ({ ...f, comments: [...f.comments, { author: "priya", body: "Can we keep the old timeout?", id: 3101 + f.comments.length, kind: "comment" }] })],
        ["PR merges", (f) => ({ ...f, state: "merged" })],
      ],
    },
    run: {
      tab: "Workflow run", target: "agent", subject: "github.run:acme/service#9182736450", watchId: "w_5c64e9218fc799f21f3763209f3412b9",
      cmd: "rouse watch run acme/service#9182736450 --target agent --once-done",
      policy: { complete: { field: "status", in: ["completed"] } },
      start: { conclusion: "", head_sha: SHA, status: "pending" },
      acts: [
        ["Run completes", (f) => ({ ...f, status: "completed", conclusion: "success" })],
        ["Runner picks it up", (f) => ({ ...f }), "<b>No wake.</b> rouse reads queued and <code>in_progress</code> both as <code>pending</code>, so nothing moved."],
      ],
    },
    http: {
      tab: "JSON endpoint", target: "agent", subject: "http.json:https://api.example.com/health", watchId: "w_89b2733b7cbadae986d7c27d83ed69a0",
      cmd: "rouse watch http https://api.example.com/health --field status --target agent --complete-when status=healthy",
      policy: { complete: { field: "status", in: ["healthy"] } },
      start: { status: "degraded" },
      acts: [
        ["Service turns healthy", (f) => ({ status: "healthy" })],
        ["Another field changes", (f) => ({ ...f }), "<b>No wake.</b> The response changed, but not in <code>status</code>. rouse compares only the fields you name."],
        ["Service goes down", (f) => ({ status: "down" })],
      ],
    },
    hook: {
      tab: "Inbound webhook", target: "agent", subject: "disk:db-1", route: "alerts",
      cmd: "POST /hooks/alerts",
      policy: { noisy: ["value"], maxNoisyWakes: 0, emitInitial: true },
      start: null,
      acts: [
        ["Alert fires", (f) => ({ status: "firing", value: f ? f.value : 91 })],
        ["Alert resolves", () => ({ status: "resolved", value: 62 })],
        ["Reminder, value moves", (f) => ({ status: f ? f.status : "firing", value: (f ? f.value : 90) + 1 })],
        ["Bad signature", null],
      ],
    },
  };

  let cur, st, eventId = 0;
  const cls = (sc, name) => ((sc.policy.quiet || []).includes(name) ? "quiet" : (sc.policy.noisy || []).includes(name) ? "noisy" : "substantive");
  const isHook = () => !!scenarios[cur].route;

  function reset(key) {
    cur = key;
    const sc = scenarios[key];
    st = { cells: sc.start ? [["200", "baseline"]] : [], last: -1, wakes: 0, dup: 0, lastId: 0, changed: [], wake: null, verdict: null, snap: { noisyWakes: 0 }, upstream: sc.start };
    if (sc.start) st.snap = { fields: sc.start, fingerprint: rouse.fingerprint(sc.start), noisyWakes: 0 };
    render();
  }

  const why = {
    quiet: (c) => `<b>No wake.</b> <code>${c.join(", ")}</code> is quiet. The change is stored and rides along with the next wake.`,
    capped: (c, max) => max === 0 ? `<b>No wake.</b> Only <code>${c.join(", ")}</code> moved. This route sets it noisy with <code>max_noisy_wakes: 0</code>.`
      : `<b>No wake.</b> <code>${c.join(", ")}</code> is noisy and its ${max} wakes are spent. A substantive change refills them.`,
    noisy: (n, max) => `<b>Wake ${n} of ${max}.</b> Comments are noisy, and this watch caps those with <code>max_noisy_wakes: ${max}</code> between substantive changes.`,
    substantive: (n, t) => `<b>One wake.</b> <code>${n}</code> went from <code>${t.before[n]}</code> to <code>${t.state[n]}</code>.`,
  };

  function step(make, note) {
    const sc = scenarios[cur];
    const fields = make(st.upstream);
    st.upstream = fields;
    const at = new Date().toISOString().replace(/\.?0*Z$/, "Z");
    const r = rouse.compare(st.snap, fields, sc.policy, at);
    st.snap = r.snap; st.changed = r.changed;
    if (isHook()) st.lastId++;
    if (r.t) {
      st.wakes++;
      st.wake = rouse.request({ ...sc, eventId: ++eventId }, r.t, SECRET);
      const main = r.changed.filter((n) => cls(sc, n) === "substantive");
      st.verdict = r.kind === "initial" ? "<b>One wake.</b> A route wakes on the first delivery for a subject." : r.kind === "noisy" ? why.noisy(r.snap.noisyWakes, sc.policy.maxNoisyWakes) : why.substantive(main.find((n) => r.t.before[n]), r.t);
      if (r.snap.completed) st.verdict += " The watch is complete, so polling stops.";
    } else if (r.changed.length) st.verdict = r.kind === "quiet" ? why.quiet(r.changed) : why.capped(r.changed, sc.policy.maxNoisyWakes);
    else st.verdict = note || (isHook() ? "<b>No wake.</b> A new delivery, but the same state." : "<b>No wake.</b> Nothing moved since the last poll.");
    if (r.t) st.last = st.cells.length;
    st.cells.push([isHook() ? "202" : "200", r.t ? "wake" : r.changed.length ? "stored" : "same"]);
    render(true);
  }

  function steady() {
    st.changed = [];
    if (isHook()) {
      st.dup++; st.cells.push(["200", "duplicate"]);
      st.verdict = `<b>No wake.</b> Delivery <code>evt_${st.lastId}</code> was seen before, so rouse answers <code>{"duplicate":true}</code>.`;
    } else {
      st.cells.push(["304", ""]);
      st.verdict = "<b>No wake.</b> 304 Not Modified. There is no body to read and nothing to compare.";
    }
    render(true);
  }
  function forged() {
    st.changed = []; st.cells.push(["401", "refused"]);
    st.verdict = "<b>No wake.</b> The HMAC does not match the body. rouse answers 401 and stores nothing.";
    render(true);
  }

  // Lays JSON out as short members filling each line up to cols characters.
  // In state, it marks only the values that differ from before.
  function layout(env, cols) {
    const flat = (v) => JSON.stringify(v, null, 1).replace(/\n\s*/g, " ");
    const isMap = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
    const same = (a, b) => b !== undefined && rouse.canonical(a) === rouse.canonical(b);
    const key = (k) => `<span class="k">${esc(JSON.stringify(k))}:</span> `;
    const text = (v) => esc(flat(v)).replace(/ -> /g, ' <span class="nb">-></span> ');
    const pair = (k, v, was, diff) => {
      if (!diff || same(v, was)) return key(k) + text(v);
      if (isMap(v) && isMap(was)) return `${key(k)}{ ${Object.entries(v).map(([n, x]) => pair(n, x, was[n], true)).join(", ")} }`;
      if (Array.isArray(v) && Array.isArray(was)) return `${key(k)}[ ${v.map((x) => (was.some((y) => same(x, y)) ? text(x) : `<mark>${text(x)}</mark>`)).join(", ")} ]`;
      return `<mark>${key(k)}${text(v)}</mark>`;
    };
    function block(o, pad, was, diff) {
      const lines = [];
      let cur = "", len = 0;
      const flush = () => { if (cur) lines.push(pad + cur); cur = ""; len = 0; };
      Object.entries(o).forEach(([k, v], i, all) => {
        const state = pad === "  " && k === "state";
        // A field missing from before did not move. A first observation has no before, so all of it is new.
        const moved = diff && (pad !== "    " || !env.before || k in env.before);
        const comma = i < all.length - 1 ? "," : "", size = k.length + 4 + flat(v).length + comma.length;
        if (isMap(v) && (state || pad.length + size > cols)) {
          flush(); lines.push(`${pad}${key(k)}{\n${block(v, pad + "  ", state ? env.before || {} : (was || {})[k] || {}, state || moved)}\n${pad}}${comma}`);
          return;
        }
        if (cur && pad.length + len + 1 + size > cols) flush();
        cur += (cur ? " " : "") + pair(k, v, (was || {})[k], moved) + comma;
        len += size + (len ? 1 : 0);
      });
      flush();
      return lines.join("\n");
    }
    return `{\n${block(env, "  ")}\n}`;
  }
  const pen = document.createElement("canvas").getContext("2d");
  const columns = (px) => { pen.font = `${px}px "Chivo Mono"`; return Math.floor(($("wake").clientWidth - (innerWidth > 960 ? 50 : 38)) / pen.measureText("0").width); };

  function render(moved) {
    const sc = scenarios[cur], done = st.snap.completed, hook = isHook();
    document.querySelectorAll(".tab").forEach((t) => { const on = t.dataset.k === cur; t.setAttribute("aria-selected", on); t.tabIndex = on ? 0 : -1; });
    $("panel").setAttribute("aria-labelledby", "tab-" + cur);
    $("panel").classList.toggle("woke", !!st.wake);
    $("cmdline").innerHTML = (hook ? "" : "$ ") + sc.cmd.replace(/--[\w-]+/g, '<span class="nb">$&</span>');
    $("status").textContent = hook ? `Last delivery ID: ${st.lastId ? "evt_" + st.lastId : "none"}` : done ? "Watch completed" : "Watch active";

    // The lane shows the latest ticks that fit, and keeps one empty slot ahead.
    const CELL = 76, fit = Math.max(3, Math.floor($("lane").clientWidth / CELL)), from = Math.max(0, st.cells.length - (fit - 1));
    const cells = st.cells.slice(from).map(([code, note]) => `<div class="cell${note === "wake" ? " w" : ""}"><i class="${note === "wake" ? "wake" : note === "refused" ? "none" : ""}"></i><span>${code}</span><em>${note}</em></div>`);
    while (cells.length < fit && !done) cells.push('<div class="cell future"><i></i></div>');
    $("lane").innerHTML = cells.join("");
    $("lane").setAttribute("aria-label", st.cells.length ? st.cells.map(([c, n]) => `${c} ${n}`.trim()).join(", ") : "No deliveries yet");
    const conn = $("conn");
    conn.hidden = !st.wake;
    conn.style.setProperty("--x", ($("lane").offsetLeft + Math.max(0, st.last - from) * CELL) + "px");
    conn.firstChild.hidden = st.last < from;

    const acts = $("acts"), had = document.activeElement && document.activeElement.dataset.act;
    acts.innerHTML = "";
    const add = (label, fn, off, solid) => {
      const b = document.createElement("button");
      b.type = "button"; b.className = "btn" + (solid ? " solid" : ""); b.textContent = label; b.disabled = !!off; b.dataset.act = label; b.onclick = fn;
      acts.append(b);
      if (had === label && !off) b.focus({ preventScroll: true });
    };
    add(hook ? "Sender retries" : "Simulate poll", steady, done || (hook && !st.lastId));
    sc.acts.forEach(([label, make, note], i) => add(label, () => (make ? step(make, note) : forged()), done, i === 0 && !st.wakes));
    add("Start over", () => reset(cur), st.cells.length <= (hook ? 0 : 1), done);

    const lastNote = st.cells.length ? st.cells[st.cells.length - 1][1] : "";
    $("verdict").className = "verdict" + (lastNote === "wake" ? " w" : "");
    $("verdict").innerHTML = st.verdict || (hook ? "<b>Waiting.</b> The route is open and nothing has been delivered yet." : "<b>Baseline stored.</b> The first poll records the state and wakes nobody.");
    const f = st.snap.fields;
    const short = (v) => typeof v !== "object" ? (v === "" ? '""' : String(v))
      : Array.isArray(v) ? (v.length ? v.length + (v.length === 1 ? " item" : " items") : "[]") : Object.entries(v).map(([k, x]) => `${k}: ${x}`).join("\n") || "{}";
    $("fields").innerHTML = f ? Object.keys(f).sort().map((n) => `<tr class="${st.changed.includes(n) ? "ch" : ""}"><td>${n}</td><td>${cls(sc, n)}</td><td>${esc(short(f[n])).replace(/\n/g, "<br>")}</td></tr>`).join("") : '<tr><td colspan="3">No snapshot yet</td></tr>';
    $("fp").textContent = st.snap.fingerprint || "none";
    const count = (n, l) => `<div><dt>${l}</dt><dd>${n}</dd></div>`;
    $("counts").innerHTML = hook ? count(st.cells.length, "Requests") + count(st.dup, "Duplicates") + count(st.wakes, "Wakes")
      : count(st.cells.length, "Polls") + count(st.wakes, "Wakes") + (sc.policy.noisy ? count(`${st.snap.noisyWakes} of ${sc.policy.maxNoisyWakes}`, "Noisy wakes used") : "");

    const w = $("wake"), top = w.scrollTop;
    $("ossl").disabled = !st.wake;
    $("sent").textContent = st.wake ? `Event ${st.wake.env.event_id}, delivered` : "Nothing sent";
    if (!st.wake) { w.innerHTML = '<p class="empty"><strong>The agent is asleep.</strong></p>'; return; }
    const { env, body, headers } = st.wake;
    const shown = headers.filter(([k]) => (innerWidth > 960 ? /^(X-|Idem)/ : /Kind|Signature/).test(k));
    w.innerHTML = `<pre class="wire"><b>POST /wake</b> <span class="k">HTTP/1.1</span>\n<span class="k">Host:</span> hooks.acme.dev\n${shown.map(([k, v]) => `<span class="k">${k}:</span> ${esc(v)}`).join("\n")}\n\n${layout(JSON.parse(body), columns(innerWidth > 960 ? 13.5 : 12))}</pre>`;
    w.scrollTop = lastNote === "wake" && moved ? 0 : top;
    $("ossl").dataset.copy = `printf '%s' '${body}' | openssl dgst -sha256 -hmac ${SECRET}`;
  }
  let wide = 0;
  new ResizeObserver(() => { if (wide && wide !== $("panel").clientWidth) render(); wide = $("panel").clientWidth; }).observe($("panel"));

  async function copy(text, b) {
    try { await navigator.clipboard.writeText(text); }
    catch (e) {
      const t = document.createElement("textarea");
      t.value = text; t.style.cssText = "position:fixed;opacity:0"; document.body.append(t); t.select(); document.execCommand("copy"); t.remove();
    }
    const was = b.textContent; if (was === "Copied") return;
    b.style.minWidth = b.offsetWidth + "px"; b.textContent = "Copied"; b.focus({ preventScroll: true });
    b.addEventListener("blur", () => { b.textContent = was; }, { once: true });
  }
  document.addEventListener("click", (e) => {
    const b = e.target.closest(".copy");
    if (b) copy(b.dataset.copy || b.closest(".cmd, .code").querySelector("code").textContent, b);
  });

  const tabs = document.querySelector(".tabs"), keys = Object.keys(scenarios);
  keys.forEach((k) => {
    const b = document.createElement("button");
    b.type = "button"; b.className = "tab"; b.id = "tab-" + k; b.dataset.k = k; b.setAttribute("role", "tab"); b.setAttribute("aria-controls", "panel"); b.textContent = scenarios[k].tab; b.onclick = () => reset(k);
    tabs.append(b);
  });
  tabs.addEventListener("keydown", (e) => {
    const d = { ArrowRight: 1, ArrowLeft: -1 }[e.key]; if (!d) return;
    const k = keys[(keys.indexOf(cur) + d + keys.length) % keys.length]; reset(k); $("tab-" + k).focus();
  });
  document.querySelectorAll(".mins").forEach((m) => { m.innerHTML = "<i></i>".repeat(30); });

  const btn = $("theme"), root = document.documentElement;
  const dark = () => (root.dataset.theme || (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light")) === "dark";
  const name = () => { btn.textContent = dark() ? "Light theme" : "Dark theme"; };
  btn.onclick = () => { root.dataset.theme = dark() ? "light" : "dark"; try { localStorage.setItem("theme", root.dataset.theme); } catch (e) {} name(); };
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", name);
  name(); reset("pr");
  document.fonts.ready.then(() => render());
})();

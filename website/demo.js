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
        ["Someone comments", (f) => ({ ...f, comments: [...f.comments, { author: "priya", body: "Can we keep the old timeout?", id: 3101 + f.comments.length, kind: "comment" }] })],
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
        ["Runner picks it up", (f) => ({ ...f }), "<b>No wake.</b> GitHub now says <code>in_progress</code>. rouse reads queued and in progress as <code>pending</code>, so the fingerprint is the same."],
      ],
    },
    http: {
      tab: "JSON endpoint", target: "agent", subject: "http.json:https://api.example.com/health", watchId: "w_89b2733b7cbadae986d7c27d83ed69a0", ref: "deploy-1182",
      cmd: "rouse watch http https://api.example.com/health --field status=service.status --target agent --complete-when status=healthy --ref deploy-1182",
      policy: { complete: { field: "status", in: ["healthy"] } },
      start: { status: "degraded" },
      acts: [
        ["Service turns healthy", (f) => ({ status: "healthy" })],
        ["Another field changes", (f) => ({ ...f }), "<b>No wake.</b> The response changed, but not in <code>service.status</code>. rouse compares only the fields you name."],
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
    st = { cells: [], wakes: 0, dup: 0, lastId: 0, changed: [], wake: null, verdict: null, snap: { noisyWakes: 0 }, upstream: sc.start };
    if (sc.start) st.snap = { fields: sc.start, fingerprint: rouse.fingerprint(sc.start), noisyWakes: 0 };
    render();
  }

  const why = {
    quiet: (c) => `<b>No wake.</b> <code>${c.join(", ")}</code> is quiet. The change is stored and rides along with the next wake.`,
    capped: (c, max) => max === 0 ? `<b>No wake.</b> Only <code>${c.join(", ")}</code> moved. This route sets it noisy with <code>max_noisy_wakes: 0</code>.`
      : `<b>No wake.</b> <code>${c.join(", ")}</code> is noisy and its ${max} wakes are spent. A substantive change refills them.`,
    noisy: (n, max) => `<b>Wake ${n} of ${max}.</b> Comments are noisy, so they wake a limited number of times between substantive changes.`,
    substantive: (c) => `<b>One wake.</b> ${c.map((n) => `<code>${n}</code>`).join(" and ")} moved.`,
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
      st.verdict = r.kind === "initial" ? "<b>One wake.</b> A route wakes on the first delivery for a subject." : r.kind === "noisy" ? why.noisy(r.snap.noisyWakes, sc.policy.maxNoisyWakes) : why.substantive(main);
      if (r.snap.completed) st.verdict += " That was the terminal state, so the watch is complete and polling stops.";
    } else if (r.changed.length) st.verdict = r.kind === "quiet" ? why.quiet(r.changed) : why.capped(r.changed, sc.policy.maxNoisyWakes);
    else st.verdict = note || (isHook() ? "<b>No wake.</b> A new delivery with the same state. The fingerprint has not moved." : "<b>No wake.</b> The state is already that. The fingerprint has not moved.");
    st.cells.push([isHook() ? "202" : "200", !!r.t]);
    render(true);
  }

  function steady() {
    st.changed = [];
    if (isHook()) {
      st.dup++; st.cells.push(["200", false]);
      st.verdict = `<b>No wake.</b> Delivery <code>evt_${st.lastId}</code> was seen before. rouse answers <code>{"duplicate":true}</code> and evaluates nothing.`;
    } else {
      st.cells.push(["304", false]);
      st.verdict = "<b>No wake.</b> 304 Not Modified. There is no body to read and nothing to compare.";
    }
    render(true);
  }
  function forged() {
    st.changed = []; st.cells.push(["401", false, true]);
    st.verdict = "<b>No wake.</b> The HMAC does not match the body. rouse answers 401 and stores nothing.";
    render(true);
  }

  // layout indents JSON but keeps a value that fits on one line there.
  function layout(v, pad) {
    const flat = JSON.stringify(v, null, 1).replace(/\n\s*/g, " ");
    if (typeof v !== "object" || v === null || (pad && flat.length < 58)) return flat;
    const inner = pad + "  ", list = Array.isArray(v);
    const items = list ? v.map((x) => inner + layout(x, inner)) : Object.entries(v).map(([k, x]) => `${inner}${JSON.stringify(k)}: ${layout(x, inner)}`);
    return `${list ? "[" : "{"}\n${items.join(",\n")}\n${pad}${list ? "]" : "}"}`;
  }
  function pretty(env, changed) {
    const lines = layout(env, "").split("\n");
    let top = "";
    return lines.map((l) => {
      const m = l.match(/^( *)"([^"]+)":/);
      if (m && m[1].length === 2) top = m[2];
      let h = esc(l).replace(/^( *)("[^"]+":)/, '$1<span class="k">$2</span>').replace(/ -> /g, ' <span class="nb">-></span> ');
      if (m && m[1].length === 4 && top === "state" && changed.includes(m[2])) h = h.replace(/(<\/span> )(.+?)(,?)$/, "$1<mark>$2</mark>$3");
      return h;
    }).join("\n");
  }

  function render(moved) {
    const sc = scenarios[cur], done = st.snap.completed;
    document.querySelectorAll(".tab").forEach((t) => { const on = t.dataset.k === cur; t.setAttribute("aria-selected", on); t.tabIndex = on ? 0 : -1; });
    $("panel").setAttribute("aria-labelledby", "tab-" + cur);
    $("cmdline").textContent = (isHook() ? "" : "$ ") + sc.cmd;
    $("status").textContent = isHook() ? `Last delivery ID: ${st.lastId ? "evt_" + st.lastId : "none"}` : done ? "Watch completed" : "Watch active";

    const cells = st.cells.map(([code, w, none]) => `<div class="cell${w ? " w" : ""}"><i class="bar${w ? " wake" : none ? " none" : ""}"></i><span>${code}</span></div>`);
    for (let i = cells.length; i < 22 && !done; i++) cells.push('<div class="cell future"><i class="bar"></i></div>');
    $("lane").innerHTML = cells.join("");
    if (moved) $("scope").scrollLeft = Math.max(0, st.cells.length * 52 - $("scope").clientWidth + 120);

    const acts = $("acts"), had = document.activeElement && document.activeElement.dataset.act;
    acts.innerHTML = "";
    const add = (label, fn, off, solid) => {
      const b = document.createElement("button");
      b.type = "button"; b.className = "btn" + (solid ? " solid" : ""); b.textContent = label; b.disabled = !!off; b.dataset.act = label; b.onclick = fn;
      acts.append(b);
      if (had === label && !off) b.focus({ preventScroll: true });
    };
    if (done) add("Start over", () => reset(cur), false, true);
    add(isHook() ? "Sender retries" : "Simulate poll", steady, done || (isHook() && !st.lastId));
    sc.acts.forEach(([label, make, note], i) => add(label, () => (make ? step(make, note) : forged()), done, i === 0 && !done));
    if (!done && st.cells.length) add("Start over", () => reset(cur));

    $("verdict").className = "verdict" + (st.cells.length && st.cells[st.cells.length - 1][1] ? " w" : "");
    $("verdict").innerHTML = st.verdict || (isHook() ? "The route is open. Nothing has been delivered yet." : "The first poll stored a baseline. Nobody was woken.");
    const f = st.snap.fields;
    const short = (v) => typeof v !== "object" ? (v === "" ? '""' : String(v).length > 20 ? String(v).slice(0, 7) : String(v))
      : Array.isArray(v) ? (v.length ? v.length + (v.length === 1 ? " item" : " items") : "[]") : Object.entries(v).map(([k, x]) => `${k}: ${x}`).join("\n") || "{}";
    $("fields").innerHTML = f ? Object.keys(f).sort().map((n) => `<tr class="${st.changed.includes(n) ? "ch" : ""}"><td>${n}</td><td>${cls(sc, n)}</td><td>${esc(short(f[n])).replace(/\n/g, "<br>")}</td></tr>`).join("") : '<tr><td colspan="3">No snapshot yet</td></tr>';
    const count = (n, l) => `<div><dt>${l}</dt><dd>${n}</dd></div>`;
    $("counts").innerHTML = isHook() ? count(st.cells.length, "Requests") + count(st.dup, "Duplicates") + count(st.wakes, "Wakes") : count(st.cells.length, "Polls") + count(st.wakes, "Wakes") + count(st.snap.noisyWakes, "Noisy budget used");

    const w = $("wake");
    if (!st.wake) { w.innerHTML = '<p class="empty"><strong>Nothing sent</strong>The agent is still asleep.</p>'; return; }
    const { env, body, headers } = st.wake;
    w.innerHTML = `<div class="wakehead"><strong>Event ${env.event_id}, delivered</strong><button type="button" class="copy" id="ossl">Copy openssl check</button></div><pre class="wire" tabindex="0" aria-label="Webhook request"><b>POST /wake</b> <span class="k">HTTP/1.1</span>\n<span class="k">Host:</span> hooks.acme.dev\n${headers.map(([k, v]) => `<span class="k">${k}:</span> ${esc(v)}`).join("\n")}\n\n${pretty(JSON.parse(body), env.changed || Object.keys(env.state))}</pre>`;
    $("ossl").dataset.copy = `printf '%s' '${body}' | openssl dgst -sha256 -hmac ${SECRET}`;
  }

  async function copy(text, b) {
    try { await navigator.clipboard.writeText(text); }
    catch (e) {
      const t = document.createElement("textarea");
      t.value = text; t.style.cssText = "position:fixed;opacity:0"; document.body.append(t); t.select(); document.execCommand("copy"); t.remove();
    }
    const was = b.textContent; if (was === "Copied") return;
    b.style.minWidth = b.offsetWidth + "px"; b.textContent = "Copied"; setTimeout(() => { b.textContent = was; }, 1400);
  }
  document.addEventListener("click", (e) => {
    const b = e.target.closest(".copy");
    if (b) copy(b.dataset.copy || b.parentElement.querySelector("code").textContent, b);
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
})();

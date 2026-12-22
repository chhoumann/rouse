// A port of the parts of rouse's transition engine the demo needs:
// canonical JSON, SHA-256 fingerprints, field classes, summaries, the wake
// envelope and its HMAC signature. The Go source is internal/transition,
// internal/target and internal/outbox.
(function (root) {
  "use strict";

  // SHA-256 in plain JS: crypto.subtle is missing on plain http origins.
  const K = [], H0 = [];
  for (let n = 2; K.length < 64; n++) {
    let prime = true;
    for (let d = 2; d * d <= n; d++) if (n % d === 0) prime = false;
    if (!prime) continue;
    const frac = (x) => ((x - Math.floor(x)) * 4294967296) | 0;
    if (H0.length < 8) H0.push(frac(Math.sqrt(n)));
    K.push(frac(Math.cbrt(n)));
  }
  function sha256(bytes) {
    const h = H0.slice();
    const len = bytes.length;
    const data = new Uint8Array(((len + 72) >> 6) << 6);
    data.set(bytes);
    data[len] = 0x80;
    const view = new DataView(data.buffer);
    view.setUint32(data.length - 8, Math.floor(len / 536870912));
    view.setUint32(data.length - 4, len << 3);
    const w = new Int32Array(64);
    const rot = (x, n) => (x >>> n) | (x << (32 - n));
    for (let off = 0; off < data.length; off += 64) {
      for (let i = 0; i < 64; i++) {
        if (i < 16) { w[i] = view.getInt32(off + i * 4); continue; }
        const a = w[i - 15], b = w[i - 2];
        w[i] = (rot(a, 7) ^ rot(a, 18) ^ (a >>> 3)) + (rot(b, 17) ^ rot(b, 19) ^ (b >>> 10)) + w[i - 16] + w[i - 7];
      }
      let [a, b, c, d, e, f, g, z] = h;
      for (let i = 0; i < 64; i++) {
        const t1 = (z + (rot(e, 6) ^ rot(e, 11) ^ rot(e, 25)) + ((e & f) ^ (~e & g)) + K[i] + w[i]) | 0;
        const t2 = ((rot(a, 2) ^ rot(a, 13) ^ rot(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))) | 0;
        z = g; g = f; f = e; e = (d + t1) | 0; d = c; c = b; b = a; a = (t1 + t2) | 0;
      }
      [a, b, c, d, e, f, g, z].forEach((v, i) => { h[i] = (h[i] + v) | 0; });
    }
    const out = new Uint8Array(32);
    const dv = new DataView(out.buffer);
    h.forEach((v, i) => dv.setInt32(i * 4, v));
    return out;
  }
  const utf8 = (s) => new TextEncoder().encode(s);
  const hex = (b) => Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
  const concat = (a, b) => { const r = new Uint8Array(a.length + b.length); r.set(a); r.set(b, a.length); return r; };
  function hmac(secret, message) {
    let key = utf8(secret);
    if (key.length > 64) key = sha256(key);
    const pad = (x) => { const p = new Uint8Array(64).fill(x); key.forEach((v, i) => { p[i] ^= v; }); return p; };
    return hex(sha256(concat(pad(0x5c), sha256(concat(pad(0x36), utf8(message))))));
  }

  const isMap = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
  // canonical: JSON with object keys sorted at every level.
  function canonical(v) {
    if (Array.isArray(v)) return "[" + v.map(canonical).join(",") + "]";
    if (isMap(v)) return "{" + Object.keys(v).sort().map((k) => JSON.stringify(k) + ":" + canonical(v[k])).join(",") + "}";
    return JSON.stringify(v);
  }
  const fingerprint = (fields) => hex(sha256(utf8(canonical(fields))));
  const same = (a, b) => canonical(a === undefined ? null : a) === canonical(b === undefined ? null : b);

  function summary(subject, t) {
    const show = (v) => (v === null || v === undefined ? "none" : String(v));
    let line = subject + ": ";
    if (t.kind === "initial") line += "first observation";
    else line += t.changed.map((name) => {
      const a = t.before[name], b = t.state[name];
      if (typeof a !== "object" && typeof b !== "object") return `${name} ${show(a)} -> ${show(b)}`;
      if (!isMap(a) || !isMap(b)) return name + " changed";
      const hints = [...new Set([...Object.keys(a), ...Object.keys(b)])].sort()
        .filter((k) => !(k in a) || !(k in b) || !same(a[k], b[k]))
        .map((k) => (!(k in a) ? "+" : !(k in b) ? "-" : "~") + k);
      return `${name} changed (${hints.join(", ")})`;
    }).join(", ");
    if (t.kind === "noisy") line += ` (noisy wake ${t.noisy_wakes})`;
    if (t.completed) line += " (completed)";
    return line;
  }

  // compare folds one observation into prev. It returns the snapshot to store
  // and the transition to deliver, or null, plus what changed and why.
  function compare(prev, fields, policy, at) {
    const fp = fingerprint(fields);
    if (fp === prev.fingerprint) return { snap: prev, t: null, changed: [], kind: null };
    const done = !!policy.complete && policy.complete.in.includes(String(fields[policy.complete.field]));
    const snap = { fields, fingerprint: fp, noisyWakes: prev.noisyWakes || 0, completed: done };
    const names = [...new Set([...Object.keys(prev.fields || {}), ...Object.keys(fields)])].sort();
    let changed = [], kind = "initial", wake = !!policy.emitInitial || done;
    if (prev.fingerprint) {
      changed = names.filter((n) => !same(prev.fields[n], fields[n]));
      const quiet = policy.quiet || [], noisy = policy.noisy || [];
      if (done || changed.some((n) => !quiet.includes(n) && !noisy.includes(n))) {
        kind = "substantive"; wake = true; snap.noisyWakes = 0;
      } else if (changed.some((n) => noisy.includes(n))) {
        kind = "noisy"; wake = snap.noisyWakes < policy.maxNoisyWakes;
        if (wake) snap.noisyWakes++;
      } else { kind = "quiet"; wake = false; }
    }
    if (!wake) return { snap, t: null, changed, kind };
    const before = {};
    changed.forEach((n) => { if (n in prev.fields) before[n] = prev.fields[n]; });
    return { snap, changed, kind, t: { kind, changed, before, state: fields, fingerprint: fp, noisy_wakes: snap.noisyWakes, completed: done, at } };
  }

  // request builds what a webhook target receives for transition t.
  function request(meta, t, secret) {
    const env = { event_id: meta.eventId, subject: meta.subject };
    if (meta.watchId) env.watch_id = meta.watchId;
    if (meta.ref) env.ref = meta.ref;
    if (meta.route) env.route = meta.route;
    env.target = meta.target;
    env.summary = summary(meta.subject, t);
    env.count = 1;
    env.kind = t.kind;
    if (t.changed.length) { env.changed = t.changed; env.before = t.before; }
    env.state = t.state;
    env.fingerprint = t.fingerprint;
    env.noisy_wakes = t.noisy_wakes;
    if (t.completed) env.completed = true;
    env.at = t.at;
    const body = "{" + Object.keys(env).map((k) => JSON.stringify(k) + ":" + canonical(env[k])).join(",") + "}";
    const headers = [["Content-Type", "application/json"], ["User-Agent", "rouse"],
      ["Idempotency-Key", `rouse:${meta.watchId || meta.route}:${meta.eventId}:${meta.target}`],
      ["X-Rouse-Event", String(meta.eventId)], ["X-Rouse-Kind", t.kind]];
    if (meta.watchId) headers.push(["X-Rouse-Watch-Id", meta.watchId]);
    if (meta.ref) headers.push(["X-Rouse-Ref", meta.ref]);
    headers.push(["X-Rouse-Signature", "sha256=" + hmac(secret, body)]);
    return { env, body, headers };
  }

  root.rouse = { compare, request, fingerprint, hmac, canonical };
})(typeof window === "undefined" ? globalThis : window);

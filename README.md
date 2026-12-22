# rouse

rouse wakes AI coding agents when something they wait on changes state. An agent registers a watch in one command and ends its turn. rouse polls GitHub pull requests, issues, workflow runs and whole repositories, or any JSON endpoint, receives webhooks, and runs a command or posts JSON when a real transition happens. Unchanged polls and duplicate webhooks never wake anyone, and a config filter keeps review-bot noise quiet.

rouse is one static Go binary with an embedded SQLite database. It needs no CGO and runs on Linux and macOS, amd64 and arm64.

## Install

Download a static binary for `linux/amd64`, `linux/arm64`, `darwin/amd64`, or `darwin/arm64` from [GitHub Releases](https://github.com/chhoumann/rouse/releases), check it against `SHA256SUMS`, and put it on your `PATH`:

```sh
V=v0.4.0
OS=$(uname -s | tr '[:upper:]' '[:lower:]')
ARCH=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/')
F=rouse_${V}_${OS}_${ARCH}.tar.gz
curl -fsSLO "https://github.com/chhoumann/rouse/releases/download/$V/$F"
curl -fsSL "https://github.com/chhoumann/rouse/releases/download/$V/SHA256SUMS" | grep " $F\$" | shasum -a 256 -c
tar -xzf "$F" rouse
sudo install rouse /usr/local/bin/
```

Or build it with Go 1.26 or later:

```sh
go install github.com/chhoumann/rouse/cmd/rouse@latest
```

`rouse version` prints the installed version.

To teach your coding agent to use rouse, copy [`skills/rouse/SKILL.md`](skills/rouse/SKILL.md) into its skills directory. For Claude Code:

```sh
mkdir -p ~/.claude/skills/rouse
curl -fsSL https://raw.githubusercontent.com/chhoumann/rouse/main/skills/rouse/SKILL.md -o ~/.claude/skills/rouse/SKILL.md
```

## Quickstart

Start the daemon with a target that appends each wake to a JSONL file:

```sh
mkdir -p ~/.rouse
cat > ~/.rouse/rouse.yaml <<'EOF'
targets:
  log:
    type: exec
    command: [tee, -a, /tmp/rouse-wakes.jsonl]
EOF

rouse serve
```

In another terminal, watch a pull request until it merges or closes:

```sh
rouse watch pr chhoumann/rouse#1 --target log --once-done
```

```
w_3f9a1c2e5b7d4f6a8c0e2b4d6f8a1c3e watching github.pr:chhoumann/rouse#1 -> log every 60s
```

rouse reads a GitHub token from `GITHUB_TOKEN`, then `GH_TOKEN`, then `gh auth token`, and looks again a minute after a miss. Fork PRs work with plain user auth. A GitHub rate limit pauses every watch until it lifts.

## How it works

rouse has four primitives. Each one knows nothing about Orca, Lookout, or any other tool. Those integrations are config files in [`examples/`](examples/).

1. **Sources** turn the world into observations, which are maps of named JSON fields. Pollers send conditional requests (`ETag`, `Last-Modified`). A `304 Not Modified` response does no work. A poll's validators are kept only once its result is stored, so a poll that fails part way never hides a change from the next one. Webhook routes authenticate each delivery, dedupe it by its delivery ID when it has one, and extract fields from the payload.
2. **The transition engine** (`internal/transition`) is a pure function, `Evaluate(prev, next, policy, now)`. It drops ignored list items and map entries, fingerprints the result as canonical JSON with SHA-256 (numbers compare by value, so `1` and `1.0` match), and compares it with the stored snapshot. A change to a substantive field always wakes and resets the noisy budget. A change to noisy fields only wakes while the budget lasts (`max_noisy_wakes`, `cooldown`). A change to quiet fields alone never wakes. Predicates can gate wakes (`emit_when`, `suppress_when`) and complete a subject (`auto_complete`). The change that completes a subject wakes unless a predicate gates it, even on its first observation or when it touched only quiet fields or noisy ones past the budget.
3. **The store** (`internal/store`) is SQLite in WAL mode. One transaction records the webhook delivery ID, the new snapshot, the audit event, and the outbox rows. A crash leaves either all of them or none.
4. **The outbox and targets** deliver wakes with one worker per target, so a slow or failing target never stalls the others. Each worker retries failures with capped exponential backoff and jitter, and marks a row dead after `max_attempts`. Each subject delivers to each target in order. With `coalesce: true`, a backlog (a laptop asleep, a target down) arrives as one wake with the latest state and a list of the earlier transitions. There are two targets: `exec` runs a command with no shell, and `webhook` posts JSON.

## Watch kinds

| Kind | Ref | Fields | Noisy | Quiet | `--once-done` stops at |
|---|---|---|---|---|---|
| `github.pr` | `owner/repo#123` | `state`, `head_sha`, `mergeable_state`, `checks`, `checks_state`, `reviews`, `comments` | `comments` | `checks` | `state` is `merged` or `closed` |
| `github.issue` | `owner/repo#45` | `state`, `labels`, `assignees`, `comments` | `comments` | none | `state` is `closed` |
| `github.run` | `owner/repo#<run id>` | `status`, `conclusion`, `head_sha` | none | none | `status` is `completed` |
| `github.repo` | `owner/repo` | `issues`, `prs`, `comments`, `reviews`, `workflows`, `workflows_state` | `comments`, `reviews` | `workflows` | set `--complete-when` |
| `http.json` | a URL | whatever `--field name=path` extracts | none | none | set `--complete-when` |

GitHub states that are still in flight (`queued`, `in_progress`) read as `pending`, so a check that starts running is not a change. `checks` maps each check run, status context and workflow run (as `workflow:<name>`) to its state. `checks_state` rolls up the checks that `ignore` leaves into `none`, `pending`, `success`, `failure`, or `action_required`. The last one means a maintainer must approve CI for a fork PR. One check finishing while `checks_state` stays the same does not wake. The `checks` map rides along when something else wakes. rouse reads every page of check runs, statuses and workflow runs, and keeps only the newest run of each workflow, so a passing re-run replaces a failed run. A workflow that fails on every fork PR would hold `checks_state` at `failure`. Ignore it by name, as in `--ignore 'checks.key~^workflow:Clean obsolete'`, and the other checks decide the rollup. `reviews` holds each reviewer's latest `APPROVED`, `CHANGES_REQUESTED` or `DISMISSED`. A `COMMENTED` review counts only as a comment, so comment filters apply to it. While GitHub recomputes mergeability, rouse keeps the last known `mergeable_state` rather than waking on `unknown`.

`github.repo` watches what a maintainer works from. `issues` and `prs` map `#<number>` to each open issue (`title`, `author`, `labels`) and pull request (`title`, `author`, `draft`, `head_sha`, `labels`). Neither changes when someone comments, so a comment that `ignore` drops moves nothing. `comments` holds the 20 newest issue, pull request and review comments that `ignore` keeps, newest first, each with `kind`, `number`, `author`, `body` and `created_at`. A comment stays until newer kept comments push it out, even after GitHub's newest page no longer shows it, so an agent that ignores its own login never wakes on its own comments, however many it posts. rouse reads back to the newest comment the last poll saw, so a burst longer than a page hides nothing. `reviews` keeps the 20 newest submitted reviews (`pr`, `author`, `state`, `body`, `submitted_at`) the same way, read on the 25 most recently updated open pull requests. A pull request that comes into those 25, say because someone commented on it, brings only the reviews submitted since the last poll, and its dismissed ones, since GitHub does not date a dismissal. `workflows` maps `workflow:<name>`, as in `checks`, to the state of the workflow's newest finished run on the default branch or for a `release` event, and `workflows_state` rolls up the ones `ignore` leaves. A run in flight, waiting on a deployment's approval, cancelled or skipped leaves its workflow at the last result, so a push whose CI passes does not wake, nor does a run a newer push cancels. A re-run of a failed run keeps the failure until the re-run finishes. A workflow whose newest run a busy one pushed off GitHub's newest 100 runs keeps its last result too, until the repository no longer has the workflow. A workflow first seen with a run in flight joins `workflows` when the run finishes. Runs on other branches or for pull requests never count, nor do GitHub's own dynamic jobs such as Dependabot updates and Pages builds. Neither does a workflow started by pushing a tag, since GitHub reports it as a push to that tag. With Actions disabled, `workflows_state` is `none`.

To skip your own activity, ignore your login: `--ignore 'comments.author=my-bot' --ignore 'reviews.author=my-bot'`. `issues` and `prs` name no actor, so a label you add or a commit you push still wakes you. `--ignore 'prs.value.author=my-bot'` drops your own pull requests, and `--ignore 'prs.value.author=dependabot[bot]'` drops Dependabot's.

An `http.json` subject drops the URL's query and user info, since those can carry credentials. Watch API responses redact the URL and mask header values the same way, and poll errors hide them too, even when the server quotes the URL back.

## CLI

```
rouse serve [--config rouse.yaml] [--listen addr] [--unix-socket path] [--db path]
rouse watch pr|issue|run <owner/repo#number> (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
rouse watch repo <owner/repo> (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
rouse watch http <url> --field <name=path>... (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
rouse list [--status S] [--ref <key>] [--json]
rouse show <id> [--json]
rouse status | routes [--json]
rouse unwatch <id> [--if-exists] [--json]
rouse unwatch --ref <key> [--json]
rouse events [--subject <subject>] [--limit N] [--json]
rouse outbox [list] [--status S] [--limit N] [--json]
rouse outbox retry <id> [--json]
rouse version | help
```

Watch options: `--target <name>`, `--arg k=v`, `--ref <key>`, `--ttl <duration>`, `--expires-at <RFC3339>`, `--interval 60s`, `--max-noisy-wakes N`, `--noisy f1,f2` and `--quiet f1,f2` (`""` for none), `--ignore 'field.path~regex'` or `'field.path=value'`, `--cooldown 10m`, `--emit-initial`, `--once-done`, `--complete-when 'field=a,b'`, `--no-verify`, and `--json`. `watch http` also takes `--field name=path` and `--header 'K: V'`.

- **Bounded lifetime (`--ttl` / `--expires-at`)**: mutually exclusive. When `now >= expires_at` before terminal completion, rouse atomically marks the watch `expired`, stops polling immediately, and enqueues a `kind: "expired"` transition event through the outbox carrying the last known snapshot state. Late polls or probes finishing at or after `expires_at` never overwrite or complete an expired watch. For config watches in `rouse.yaml`, changing `ttl` or `expires_at` on restart deterministically recomputes the watch's deadline (`created_at + ttl` for relative TTL).
- **Per-watch HTTP webhook callbacks (`--webhook-target` / `--webhook-url`)**: delivers transitions and expiry events through the same transactional SQLite outbox (isolated per target, or `@webhook` for standalone inline callbacks), standalone or combined with `--target`.
  - **Operator-configured webhook targets (recommended):** define a `type: webhook` target in `rouse.yaml` with either fixed `url` or scoped `url_prefix` (mutually exclusive), plus operator credentials (`bearer`, `secret`, `secret_headers`, `secret_env`, `headers`, `method`, `signature_header`). Watches reference it with `--webhook-target <name>` (and `--webhook-url <url>` matching `url_prefix`, or omitted for fixed-`url` targets) and may customize `--webhook-method <POST|PUT|PATCH>`, non-secret `--webhook-header 'K: V'`, `--webhook-body <json>`, and `--webhook-expire-body <json>`. Credentials come exclusively from the operator target and cannot be overridden by watches.
  - **API vs config policy:** `POST /api/v1/watches` rejects any API-supplied credential refs (`bearer`, `secret`, `secret_headers`) with `403 Forbidden`. Standalone inline webhooks without `--webhook-target` are disabled over the API by default (fail-closed) unless the operator explicitly configures `inline_webhooks.allowed_url_prefixes` in `rouse.yaml`. The allowlist is checked again on each delivery, so taking a prefix off it also stops the watches that already use it, and the wakes they queued before an `unwatch`. Watches declared directly in `rouse.yaml` may use inline `webhook` with `env:VAR` / `file:/abs/path` secret refs (following symlinks to regular files) and any `http(s)` URL. Resolved values of `env:` / `file:` secret references are never persisted in SQLite, watch specs, API responses, or logs and are resolved fresh on each delivery; literal watch/webhook settings (such as URL, method, non-secret headers, and body templates) are persisted in SQLite (with URL query params redacted in API responses and logs), and legacy `secret_env` on config webhook targets is read from the environment at daemon startup.
  - **Custom JSON bodies:** `--webhook-body` and `--webhook-expire-body` support JSON-safe string-leaf interpolation (including Unicode-escaped placeholders) of `{{delivery_id}}`, `{{event_id}}`, `{{watch_id}}`, `{{ref}}`, `{{subject}}`, `{{kind}}`, `{{summary}}`, and `{{at}}`.
- **External correlation key (`--ref`)**: stored as `WatchSpec.external_ref` (distinct from the source `WatchSpec.ref` like `owner/repo#123` or URL), indexed in SQLite, surfaced as `ref` in `Watch`, `Event`, `Envelope`, `rouse list`, and `rouse show`. `rouse unwatch --ref <key>` (or authenticated `DELETE /api/v1/watches?ref=<key>`) idempotently cancels all active watches matching `<key>`, stopping polling immediately and exiting 0 (`--json` reports `{"ref":"<key>","cancelled":0,"ids":[]}` when none match). `rouse unwatch <id> --if-exists` (or `DELETE /api/v1/watches/{id}?if_exists=true`) similarly exits 0 when the watch is already absent.

By default, `rouse watch` runs an initial poll to verify the source and record the baseline, failing fast if the source cannot be read; pass `--no-verify` to skip that check and register immediately (for example when offline or targeting a not-yet-live endpoint). A watch fails when its target's command reads an `--arg` it was not given. Poll `--header` values are sent as written: only watches in the config file expand `${ENV}`, so an API client cannot send the daemon's secrets to a poll URL it picks. Every command takes `-h` or `--help`.

Client commands talk to the daemon over a Unix socket (`$ROUSE_SOCKET`, default `~/.rouse/rouse.sock`). To reach a remote daemon, set `ROUSE_URL` and `ROUSE_TOKEN`. The daemon serves the API over HTTP only when the env var named by `api_token_env` (default `ROUSE_TOKEN`) is set, and every request needs `Authorization: Bearer <token>`. Exit code 2 means bad usage. Exit code 1 means the command failed.

[`skills/rouse/SKILL.md`](skills/rouse/SKILL.md) teaches coding agents to register a watch and stop, instead of running `gh pr checks --watch` or a sleep loop.

## Config

`rouse serve` reads `--config`, or `~/.rouse/rouse.yaml` when it exists. Unknown keys are errors, and the whole file is checked before the daemon touches its database. The database is readable only by its owner. A second `rouse serve` on the same database, even through a symlink, exits without changing it. A config watch whose kind or ref changes starts over with a new baseline, even when only the URL query changed. `$ROUSE_HOME` moves `~/.rouse`.

```yaml
listen: 127.0.0.1:7979        # TCP for /hooks/* and the token-protected API
unix_socket: ~/.rouse/rouse.sock
db: ~/.rouse/rouse.db
api_token_env: ROUSE_TOKEN
github_api_url: https://api.github.com
dedupe_ttl: 24h               # how long webhook delivery IDs are remembered
retention: 30d                # how long delivered/dead outbox rows, events, retired API watches, and idle snapshots are kept (off or 0s disables)

defaults:                     # layered under every watch of a kind
  github.pr:
    max_noisy_wakes: 3
    ignore:
      - field: comments
        match: {author: {regex: '\[bot\]$'}, body: {regex: '(?i)review triggered'}}
      - field: checks
        match: {key: {regex: '^workflow:Clean obsolete'}}

targets:
  agent:
    type: exec                # or webhook
    command: [notify, --to, "{{.Args.to}}", --, "{{.Summary}}"]
    timeout: 30s
    coalesce: true
    max_attempts: 300
  bot:
    type: webhook
    url: https://bot.example.com/wake
    headers: {Authorization: "Bearer ${BOT_TOKEN}"}
    secret_env: BOT_SECRET    # signs the body: X-Rouse-Signature: sha256=<hex>
  api_callbacks:
    type: webhook
    url_prefix: https://service.example.com/api/items/
    bearer: env:SERVICE_TOKEN # or file:/abs/path (resolved at delivery time)
    secret: env:SERVICE_HMAC  # optional HMAC-SHA256 signing secret

inline_webhooks:
  allowed_url_prefixes: []    # fail-closed by default for API inline webhooks without --webhook-target

routes:                       # POST /hooks/<name>
  - name: alerts
    auth: {type: hmac-sha256, header: X-Signature, prefix: "sha256=", secret_env: ALERT_SECRET}
    delivery_header: X-Delivery-Id   # dedupe key; or delivery_field: <path> in the signed body
    items: alerts                    # optional: each array element is one observation
    match: {labels.severity: {in: [page]}}
    subject: "{{.rule}}:{{.subject}}"
    fields: {status: status, value: value}
    targets: [bot]
    fold: false               # true: poll the watch with this subject now, instead
    policy:
      noisy: [value]
      max_noisy_wakes: 0
      emit_when: {status: {in: [firing, resolved]}}

watches:                      # declarative watches, kept in sync with the file
  - id: release-pr
    kind: github.pr
    ref: acme/app#7
    target: agent
    args: {to: me}
    once_done: true
    # headers: {Authorization: "Bearer ${CI_TOKEN}"}   # http.json; config watches expand ${ENV}
```

A policy has these keys: `noisy`, `quiet`, `ignore`, `emit_initial` (default `false` for watches and `true` for routes), `max_noisy_wakes` (default 3), `cooldown`, `emit_when`, `suppress_when`, and `auto_complete`. A condition is `{equals: x}`, `{in: [x, y]}`, or `{regex: re}`. Predicate paths read the new fields, and `prev.<field>` reads the previous ones. `ignore` drops the items of a list field, or the entries of a map field, that match. A map entry has the paths `key` and `value`, and `value.<path>` reads into an object value. A layer's `noisy` takes its fields out of the inherited `quiet`, and the other way round, so `--noisy checks` makes a pull request's checks noisy, and `--quiet ""` makes every check change wake. Auth types are `hmac-sha256`, `bearer`, `header`, and `none`. `none` is allowed only when `listen` is a loopback address, and refuses any request with an `Origin` header, so a web page open in a browser on the same machine cannot post to it. Header credentials are checked before the body is read.

A delivery with an ID seen within `dedupe_ttl` changes nothing. A delivery without one is always evaluated, and a repeat of the stored state wakes no one, so an alert that fires, resolves and fires again wakes each time. An `hmac-sha256` signature covers the body and not the `delivery_header`, so a captured delivery replayed under a fresh header ID is evaluated again. When the signed payload carries an ID, use `delivery_field` instead.

Delivered and dead outbox rows, unreferenced events, retired API watches (completed or expired), dead snapshots for retired watches, and idle webhook route snapshots are pruned hourly once older than `retention` (default `30d`; accepts Go durations like `720h` or `<N>d`, and `off`, `0s`, or `0` to keep history indefinitely). Active watches, config watches, actively reminded webhook route subjects, and pending or delivering outbox rows and their events are never pruned.

## Wake envelope

The summary names up to four keys of a changed map: `+` added, `-` removed, `~` changed, as in `prs changed (+#45, ~#12)` or `checks changed (~lint)`. For `github.repo` comments, it names up to four affected issue or pull request targets and authors, as in `comments changed (#2351 by alice, #2352 by bot[bot])`, appending `+N more` when more changed. The full maps and lists ride in `state` and `before`.

`exec` targets get the envelope on stdin as one JSON line, and `ROUSE_EVENT_ID`, `ROUSE_SUBJECT`, `ROUSE_WATCH_ID`, `ROUSE_REF`, `ROUSE_ROUTE`, `ROUSE_TARGET`, `ROUSE_KIND`, `ROUSE_SUMMARY`, `ROUSE_COUNT`, and `ROUSE_ARG_<KEY>` in the environment. The program, `command[0]`, is literal. Other argv elements are Go templates over the envelope, such as `{{.Args.to}}` or `{{.Subject}}`. Adding a watch or route runs them on its args, and fails if they read an arg it lacks on the path those args take. Read an optional arg with `index`, as in `{{with index .Args "quiet"}}-q{{end}}`. Put `--` before an operand that comes from the outside, so it cannot read as a flag. `webhook` targets and per-watch webhook callbacks send a deterministic `Idempotency-Key` header (`rouse:<watch_id|route>:<event_id>:<target>`), `X-Rouse-Event`, `X-Rouse-Kind`, plus `X-Rouse-Watch-ID` and `X-Rouse-Ref` when non-empty, alongside the JSON body (the canonical envelope by default, or the rendered `--webhook-body` / `--webhook-expire-body`). A redirect counts as a failed delivery, and errors never quote the target's URL query or credentials. A summary longer than 64 KiB is cut, so it always fits in an argument.

```json
{
  "event_id": 12,
  "subject": "github.pr:acme/app#7",
  "watch_id": "w_3f9a1c2e5b7d4f6a8c0e2b4d6f8a1c3e",
  "target": "agent",
  "args": {"to": "me"},
  "summary": "github.pr:acme/app#7: checks_state pending -> failure (+1 earlier)",
  "count": 2,
  "kind": "substantive",
  "changed": ["checks_state"],
  "before": {"checks_state": "pending"},
  "state": {"state": "open", "head_sha": "4f2a9c1", "checks_state": "failure"},
  "fingerprint": "5d2c8e7b...",
  "noisy_wakes": 0,
  "at": "2026-12-11T14:49:21Z",
  "coalesced": [{"event_id": 11, "kind": "noisy", "changed": ["comments"], "summary": "github.pr:acme/app#7: comments changed (noisy wake 1)", "at": "2026-12-11T14:47:02Z"}]
}
```

Delivery is at least once. A crash between a target accepting a wake and rouse recording it re-delivers that wake when rouse restarts. Use `event_id` to dedupe.

When a live watch fails permanently (HTTP 404, 410, 401 after token refresh, or non-rate-limit 403) or hits 5 consecutive transient poll failures, rouse emits one wake with `"kind": "error"`, an `"error"` field carrying the redacted poll error, and summary `"<subject>: poll error: <redacted error>"`. Polling backs off exponentially (capped at `max(interval, 1h)`) without sending further error wakes until a subsequent poll succeeds, which resets the failure count and restores normal polling. Rate-limit responses (`429` or rate-limit `403`) defer polling, for at most a day, without triggering an error wake.

## Examples

- [`examples/github-fork-pr.yaml`](examples/github-fork-pr.yaml) watches a fork PR, ignores review-bot acks, and caps comment wakes.
- [`examples/github-repo.yaml`](examples/github-repo.yaml) watches a whole repository and never wakes on the agent's own comments and reviews.
- [`examples/orca-target.yaml`](examples/orca-target.yaml) wakes an Orca chat with `orca agent send`, headless or over SSH.
- [`examples/t3-target.yaml`](examples/t3-target.yaml) wakes a T3 Code thread through a webhook or a script.
- [`examples/lookout-alerts.yaml`](examples/lookout-alerts.yaml) routes Lookout alerts and stays silent on reminders.
- [`examples/alertmanager-alerts.yaml`](examples/alertmanager-alerts.yaml) routes Prometheus Alertmanager groups, one subject per alert.
- [`examples/systemd/rouse.service`](examples/systemd/rouse.service) runs rouse as a hardened service.

## Verification

```sh
go vet ./...
go test -race ./...
```

The suite covers these checks:

- Property tests drive the engine with random sequences against an independent model.
- A randomized crash test interleaves enqueues, deliveries, failures, database closes, and clock jumps, then checks that no wake is lost or re-delivered after it was marked delivered.
- A stress test overlaps webhooks and their duplicates, polls, folds, expiry, unwatching, retries and pruning on one daemon, then checks that each transition reached its targets once and in order.
- `internal/daemon/e2e_test.go` runs the daemon against a fake GitHub API and real webhooks.
- `cmd/rouse/smoke_test.go` builds the binary and drives `rouse serve` with the CLI.
- `TestExamplesLoad` starts a daemon from every file in `examples/`.

[`spec/RouseCore.tla`](spec/RouseCore.tla) models the engine, outbox, dedupe with TTL expiry, dead letters and completion. [`spec/RouseWatch.tla`](spec/RouseWatch.tla) models one watch's polls, expiry, cancellation and deliveries across shutdowns and crashes. TLC and Spock check both, and Spock checks traces of the real store and worker against them. See [`spec/README.md`](spec/README.md) for how to run them.

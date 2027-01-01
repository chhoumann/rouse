# rouse reference

Every flag, field and guarantee, in one place. For a first look, start with the [README](../README.md).

- [How it works](#how-it-works)
- [Watch kinds](#watch-kinds)
- [CLI](#cli)
- [Config](#config)
- [Wake envelope](#wake-envelope)
- [Tracing](#tracing)
- [Verification](#verification)

## How it works

rouse has four parts. None of them knows about a particular agent or chat tool. Those integrations are config files in [`examples/`](../examples/).

1. **Sources** turn the world into observations, which are maps of named JSON fields. Pollers send conditional requests (`ETag`, `Last-Modified`). A `304 Not Modified` response does no work. A poll's validators are kept only once its result is stored, so a poll that fails part way never hides a change from the next one. Webhook routes authenticate each delivery, dedupe it by its delivery ID when it has one, and extract fields from the payload.
2. **The transition engine** (`internal/transition`) is a pure function, `Evaluate(prev, next, policy, now)`. It drops ignored list items and map entries, fingerprints the result as canonical JSON with SHA-256 (numbers compare by value, so `1` and `1.0` match), and compares it with the stored snapshot. A change to a substantive field always wakes. A change to noisy fields alone wakes too, unless the policy limits it: `max_noisy_wakes` caps such wakes until the next substantive change, and `cooldown` spaces them. A change to quiet fields alone never wakes. Predicates can gate wakes (`emit_when`, `suppress_when`) and complete a subject (`auto_complete`). The change that completes a subject wakes unless a predicate gates it, even on its first observation or when it touched only quiet fields or noisy ones past the budget.
3. **The store** (`internal/store`) is SQLite in WAL mode. One transaction records the webhook delivery ID, the new snapshot, the audit event, and the outbox rows. A crash leaves either all of them or none.
4. **The outbox and targets** deliver wakes. Each watch, and each subject of a route, has its own queue per target. A queue delivers in order and one at a time, and different queues deliver at the same time, so a slow or failing receiver holds up only its own. A failure is retried with capped exponential backoff and jitter until the wake is delivered, reaches a limit you set, or fails [permanently](#failed-deliveries). With `coalesce: true`, a backlog (a laptop asleep, a target down) arrives as one wake with the latest state and a list of the earlier transitions. There are two targets: `exec` runs a command with no shell, and `webhook` posts JSON.

## Watch kinds

| Kind | Ref | Fields | Noisy | Quiet | `--once-done` stops at |
|---|---|---|---|---|---|
| `github.pr` | `owner/repo#123` | `state`, `head_sha`, `mergeable_state`, `checks`, `checks_state`, `reviews`, `comments` | `comments` | `checks` | `state` is `merged` or `closed` |
| `github.issue` | `owner/repo#45` | `state`, `labels`, `assignees`, `comments` | `comments` | none | `state` is `closed` |
| `github.run` | `owner/repo#<run id>` | `status`, `conclusion`, `head_sha` | none | none | `status` is `completed` |
| `github.repo` | `owner/repo` | `issues`, `prs`, `comments`, `reviews`, `workflows`, `workflows_state` | `comments`, `reviews` | `workflows` | set `--complete-when` |
| `http.json` | a URL | whatever `--field name=path` extracts | none | none | set `--complete-when` |

GitHub states that are still in flight (`queued`, `in_progress`) read as `pending`, so a check that starts running is not a change. `checks` maps each check run, status context and workflow run (as `workflow:<name>`) to its state. `checks_state` rolls up the checks that `ignore` leaves into `none`, `pending`, `success`, `failure`, or `action_required`. The last one means a maintainer must approve CI for a fork PR. One check finishing while `checks_state` stays the same does not wake. The `checks` map rides along when something else wakes. rouse reads every page of check runs, statuses and workflow runs, and keeps only the newest run of each workflow, so a passing re-run replaces a failed run. A workflow that fails on every fork PR would hold `checks_state` at `failure`. Ignore it by name, as in `--ignore 'checks.key~^workflow:Clean obsolete'`, and the other checks decide the rollup. `reviews` holds each reviewer's latest `APPROVED`, `CHANGES_REQUESTED` or `DISMISSED`. A `COMMENTED` review counts only as a comment, so comment filters apply to it. While GitHub recomputes mergeability, rouse keeps the last known `mergeable_state` rather than waking on `unknown`.

`github.repo` watches what a maintainer works from. `issues` and `prs` map `#<number>` to each open issue (`title`, `author`, `labels`) and pull request (`title`, `author`, `draft`, `head_sha`, `labels`). Neither changes when someone comments, so a comment that `ignore` drops moves nothing. `comments` holds the issue, pull request and review comments that `ignore` keeps, newest first, each with `kind`, `number`, `author`, `body` and `created_at`. A comment stays while its issue or pull request is open, and after that until the next new comment, so an agent that ignores its own login never wakes on its own comments, however many it posts. The first poll takes GitHub's newest page of comments, or reads on until one holds a comment that `ignore` keeps. Each later one reads back to the newest comment the last poll saw, so a burst longer than a page hides nothing. `reviews` keeps submitted reviews (`pr`, `author`, `state`, `body`, `submitted_at`) the same way, and reads them on every open pull request. After the first poll, that takes requests only for the pull requests that were updated since. `workflows` maps `workflow:<name>`, as in `checks`, to the state of the workflow's newest finished run on the default branch or for a `release` event, and `workflows_state` rolls up the ones `ignore` leaves. A run in flight, waiting on a deployment's approval, cancelled or skipped leaves its workflow at the last result, so a push whose CI passes does not wake, nor does a run a newer push cancels. A re-run of a failed run keeps the failure until the re-run finishes. A workflow without a run among GitHub's newest 100 is asked for its own runs, however old, so a busy one never hides it. That holds while its file is in `.github/workflows` on the default branch and it is enabled. Otherwise it leaves `workflows` once newer runs push its last one off those 100, so an old failure of a deleted workflow never holds `workflows_state`. The GitHub token needs the `Contents: read` permission for this. Without it, rouse logs a warning, and a workflow whose last run is off those 100 keeps its last state. A workflow first seen with a run in flight joins `workflows` when the run finishes. Runs on other branches or for pull requests never count, nor do GitHub's own dynamic jobs such as Dependabot updates and Pages builds. Neither does a workflow started by pushing a tag, since GitHub reports it as a push to that tag. With Actions disabled, `workflows_state` is `none`.

To skip your own activity, ignore your login: `--ignore 'comments.author=my-bot' --ignore 'reviews.author=my-bot'`. `issues` and `prs` name no actor, so a label you add or a commit you push still wakes you. `--ignore 'prs.value.author=my-bot'` drops your own pull requests, and `--ignore 'prs.value.author=dependabot[bot]'` drops Dependabot's.

An `http.json` subject drops the URL's query and user info, since those can carry credentials. Watch API responses and errors drop the user info and mask header values. In a query they redact the values of parameters whose name says that they hold a credential, whatever their length, so `?q=build&page=2&token=abc` reads `?q=build&page=2&token=[redacted]`. Such names are, in any case, those with `secret`, `token`, `password`, `passwd`, `passphrase`, `signature`, `credential`, `bearer`, `session`, `authorization`, `apikey` or `accesskey` in them, those with a word that ends in `key`, `auth`, `sig`, `pwd` or `jwt`, and those with the word `code`, `otp`, `pass`, `pw`, `sid` or `sign`, but not `status_code` and the like. A value without a name, as in `?abc123` or `?=abc123`, and a value that is itself a URL with a credential are redacted too. Errors hide the same values when the server quotes them back, also when it escapes them once in one of the usual ways for JSON, a URL or HTML. Everything in the path, and a query value under any other name, is stored, logged and shown as written, so put such a credential in the value of a header instead. A header name with characters that HTTP does not allow is refused, and in `rouse.yaml` it stops the daemon from starting.

## CLI

```
rouse serve [--config rouse.yaml] [--listen addr] [--unix-socket path] [--db path]
rouse watch pr|issue|run <owner/repo#number> (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
rouse watch repo <owner/repo> (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
rouse watch http <url> --field <name=path>... (--target <name> | --webhook-target <name> | --webhook-url <url>) [options]
rouse list [--status S] [--ref <key>] [--json]
rouse show <id> [--json]
rouse update <id> --interval <dur> [--json]
rouse status | routes [--json]
rouse unwatch <id> [--if-exists] [--json]
rouse unwatch --ref <key> [--json]
rouse events [--subject <subject>] [--limit N | --all] [--before <id>] [--after <id>] [--json]
rouse outbox [list] [--status S] [--limit N | --all] [--before <id>] [--after <id>] [--json]
rouse outbox retry <id> [--json]
rouse version | help
```

Watch options: `--target <name>`, `--arg k=v`, `--ref <key>`, `--ttl <duration>`, `--expires-at <RFC3339>`, `--interval 60s`, `--max-noisy-wakes N`, `--noisy f1,f2` and `--quiet f1,f2` (`""` for none), `--ignore 'field.path~regex'` or `'field.path=value'`, `--cooldown 10m`, `--emit-initial`, `--once-done`, `--complete-when 'field=a,b'`, `--outage-after 5` (or `10m`), `--poll-backoff-max 1h`, `--no-verify`, and `--json`. `watch http` also takes `--field name=path` and `--header 'K: V'`.

- **Bounded lifetime (`--ttl` / `--expires-at`)**: mutually exclusive. When `now >= expires_at` before terminal completion, rouse atomically marks the watch `expired`, stops polling immediately, and enqueues a `kind: "expired"` transition event through the outbox carrying the last known snapshot state. Late polls or probes finishing at or after `expires_at` never overwrite or complete an expired watch. For config watches in `rouse.yaml`, changing `ttl` or `expires_at` on restart deterministically recomputes the watch's deadline (`created_at + ttl` for relative TTL), and an expired watch whose new deadline is still ahead polls again.
- **Per-watch HTTP webhook callbacks (`--webhook-target` / `--webhook-url`)**: delivers transitions and expiry events through the same transactional SQLite outbox (isolated per target, or `@webhook` for standalone inline callbacks), standalone or combined with `--target`.
  - **Operator-configured webhook targets (recommended):** define a `type: webhook` target in `rouse.yaml` with either fixed `url` or scoped `url_prefix` (mutually exclusive), plus operator credentials (`bearer`, `secret`, `secret_headers`, `secret_env`, `headers`, `method`, `signature_header`). Watches reference it with `--webhook-target <name>` (and `--webhook-url <url>` matching `url_prefix`, or omitted for fixed-`url` targets) and may customize `--webhook-method <POST|PUT|PATCH>`, non-secret `--webhook-header 'K: V'`, `--webhook-body <json>`, and `--webhook-expire-body <json>`. Credentials come exclusively from the operator target and cannot be overridden by watches.
  - **API vs config policy:** `POST /api/v1/watches` rejects any API-supplied credential refs (`bearer`, `secret`, `secret_headers`) with `403 Forbidden`. Standalone inline webhooks without `--webhook-target` are disabled over the API by default (fail-closed) unless the operator explicitly configures `inline_webhooks.allowed_url_prefixes` in `rouse.yaml`. The allowlist is checked again on each delivery, so taking a prefix off it also stops the watches that already use it, and the wakes they queued before an `unwatch`. Watches declared directly in `rouse.yaml` may use inline `webhook` with `env:VAR` / `file:/abs/path` secret refs (following symlinks to regular files) and any `http(s)` URL. Resolved values of `env:` / `file:` secret references are never persisted in SQLite, watch specs, API responses, or logs and are resolved fresh on each delivery; literal watch/webhook settings (such as URL, method, non-secret headers, and body templates) are persisted in SQLite (with URL query params redacted in API responses and logs), and legacy `secret_env` on config webhook targets is read from the environment at daemon startup.
  - **Custom JSON bodies:** `--webhook-body` and `--webhook-expire-body` support JSON-safe string-leaf interpolation (including Unicode-escaped placeholders) of `{{delivery_id}}`, `{{event_id}}`, `{{watch_id}}`, `{{ref}}`, `{{subject}}`, `{{kind}}`, `{{summary}}`, and `{{at}}`.
- **External correlation key (`--ref`)**: stored as `WatchSpec.external_ref` (distinct from the source `WatchSpec.ref` like `owner/repo#123` or URL), indexed in SQLite, surfaced as `ref` in `Watch`, `Event`, `Envelope`, `rouse list`, and `rouse show`. `rouse unwatch --ref <key>` (or authenticated `DELETE /api/v1/watches?ref=<key>`) idempotently cancels all active watches matching `<key>`, stopping polling immediately and exiting 0 (`--json` reports `{"ref":"<key>","cancelled":0,"ids":[]}` when none match). `rouse unwatch <id> --if-exists` (or `DELETE /api/v1/watches/{id}?if_exists=true`) similarly exits 0 when the watch is already absent.
- **In-place interval update (`rouse update <id> --interval <dur>`)**: sends `PATCH /api/v1/watches/{id}` with `{"interval":"<dur>"}` to change an active API watch's poll interval without changing its watch ID, snapshot state, cursor, or event history. `next_poll_at` is rescheduled cleanly from `last_poll_at + interval` (clamped to now and never pulled earlier than an active rate-limit or error-backoff hold, and preserving any pending folded-delivery nudge). Rejects invalid intervals (`400`), missing watches (`404`), and config or completed/expired watches (`409`).
- **Long histories (`rouse events`, `rouse outbox`)**: newest first, 20 events or 50 outbox rows unless `--limit` says otherwise. `--all` lists every row. When rows are left out, the last line names the flag that continues, such as `--before 1234`. `--after <id>` lists oldest first, so `--after 0` starts at the beginning, and passing the last ID seen lists what is new. Rows that come or go between two pages never repeat or hide others. `GET /api/v1/events` and `GET /api/v1/outbox` take the same as `limit` (`0` for all), `before_id` and `after_id`. The body is an array of rows. If it leaves any out, the response has the header `X-Rouse-Has-More: true`, and the cursor for the next page in `X-Rouse-Next-Before-Id`, or in `X-Rouse-Next-After-Id` when the request had `after_id`.

By default, `rouse watch` runs an initial poll to verify the source and record the baseline, failing fast if the source cannot be read; pass `--no-verify` to skip that check and register immediately (for example when offline or targeting a not-yet-live endpoint). A watch fails when its target's command reads an `--arg` it was not given. Poll `--header` values are sent as written: only watches in the config file expand `${ENV}`, so an API client cannot send the daemon's secrets to a poll URL it picks. Every command takes `-h` or `--help`.

Client commands talk to the daemon over a Unix socket (`$ROUSE_SOCKET`, default `~/.rouse/rouse.sock`). To reach a remote daemon, set `ROUSE_URL` and `ROUSE_TOKEN` (using either a client's dedicated token from `api_tokens` or the legacy shared token). The daemon serves the API over HTTP only when `api_tokens` is configured or the env var named by `api_token_env` (default `ROUSE_TOKEN`) is set, and every request needs `Authorization: Bearer <token>`. Exit code 2 means bad usage. Exit code 1 means the command failed. A command waits for as long as the daemon takes to answer, which for `rouse watch` includes the initial poll. Interrupt it to give up.

[`skills/rouse/SKILL.md`](../skills/rouse/SKILL.md) teaches coding agents to register a watch (`rouse watch pr`, or `rouse watch run` for post-merge and non-PR runs) and stop, instead of running `gh pr checks --watch`, default `gh run watch` (3s polling), or a sleep loop. If a session must wait inline, it recommends `gh event listen` for GitHub PRs or at most one `gh run watch --interval 60` for a non-PR run.

## Config

`rouse serve` reads `--config`, or `~/.rouse/rouse.yaml` when it exists. Unknown keys are errors, and the whole file is checked before the daemon touches its database. The database is readable only by its owner. A second `rouse serve` on the same database, even through a symlink, exits without changing it. A config watch whose kind or ref changes starts over with a new baseline, even when only the URL query changed. `$ROUSE_HOME` moves `~/.rouse`.

```yaml
listen: 127.0.0.1:7979        # TCP for /hooks/* and the token-protected API
unix_socket: ~/.rouse/rouse.sock
db: ~/.rouse/rouse.db
api_token_env: ROUSE_TOKEN    # optional legacy single bearer token env var
api_tokens:                   # named, individually revocable client tokens (preferred)
  - name: ci-runner
    token_file: /run/credentials/rouse/ci-runner
  - name: worker-a
    token_env: ROUSE_TOKEN_WORKER_A
  - name: ops-client
    token_file: /run/credentials/rouse/ops-client
    revoked: true
github_api_url: https://api.github.com
dedupe_ttl: 24h               # how long webhook delivery IDs are remembered (default for good)
retention: 30d                # how long settled outbox rows, events, retired API watches, and idle snapshots are kept (default for good, as with off or 0s)
max_db_bytes: 1000000000      # prune the oldest events and their settled wakes above this (default no limit)
prune_interval: 1h            # how often those three are applied (default 1h, or dedupe_ttl or retention if shorter)
outage_after: 5               # poll failures in a row, or how long they go on (10m), before one error wake (default 5)
poll_backoff_max: 1h          # longest wait between polls during an outage (default 1h)
max_body_bytes: 100000000     # largest polled response, API request and webhook delivery (default no limit)
hook_read_timeout: 10s        # how long a webhook delivery may take to arrive (default 10s)
shutdown_timeout: 30s         # how long a shutdown waits for requests under way (default until they end)

defaults:                     # layered under every watch of a kind
  github.pr:
    max_noisy_wakes: 3          # default no limit
    ignore:
      - field: comments
        match: {author: {regex: '\[bot\]$'}, body: {regex: '(?i)review triggered'}}
      - field: checks
        match: {key: {regex: '^workflow:Clean obsolete'}}

targets:
  agent:
    type: exec                # or webhook
    command: [notify, --to, "{{.Args.to}}", --, "{{.Summary}}"]
    timeout: 30s              # per attempt (default none)
    coalesce: true
    max_attempts: 100         # then mark the wake dead (default no limit)
    retry_deadline: 24h       # the same, by time since the wake was queued (default none)
    backoff_base: 1s          # wait after the first failure, doubling with each one (default 1s)
    backoff_max: 5m           # up to this (default 5m)
    concurrency: 4            # deliveries in flight at once (default no limit)
    permanent_exit_codes: [65] # exec only: mark the wake dead at once (default none)
    unwatch_exit_codes: [67]   # exec only: drop the wake and unwatch (default none)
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
  timeout: 30s                # this and the retry and concurrency keys of a target apply to all inline webhooks

routes:                       # POST /hooks/<name>
  - name: alerts
    auth: {type: hmac-sha256, header: X-Signature, prefix: "sha256=", secret_env: ALERT_SECRET}
    delivery_header: X-Delivery-Id   # dedupe key; or delivery_field: <path> in the signed body
    items: alerts                    # optional: each array element is one observation
    match: {labels.severity: {in: [page]}}
    subject: "{{.rule}}:{{.subject}}"
    fields: {status: status, value: value}
    targets: [bot]
    max_body_bytes: 5000000   # default the max_body_bytes above
    fold: false               # true: poll the watch with this subject now, instead (see below)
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
    outage_after: 30m         # this and poll_backoff_max replace the ones above
    # headers: {Authorization: "Bearer ${CI_TOKEN}"}   # http.json; config watches expand ${ENV}
```

A policy has these keys: `noisy`, `quiet`, `ignore`, `emit_initial` (default `false` for watches and `true` for routes), `max_noisy_wakes` (default no limit, and `0` means that noisy changes never wake), `cooldown`, `emit_when`, `suppress_when`, and `auto_complete`. A condition is `{equals: x}`, `{in: [x, y]}`, or `{regex: re}`. Predicate paths read the new fields, and `prev.<field>` reads the previous ones. `ignore` drops the items of a list field, or the entries of a map field, that match. A map entry has the paths `key` and `value`, and `value.<path>` reads into an object value. A layer's `noisy` takes its fields out of the inherited `quiet`, and the other way round, so `--noisy checks` makes a pull request's checks noisy, and `--quiet ""` makes every check change wake. Auth types are `hmac-sha256`, `bearer`, `header`, and `none`. `none` is allowed only when `listen` is a loopback address, and refuses any request with an `Origin` header, so a web page open in a browser on the same machine cannot post to it. Header credentials are checked before the body is read.

A delivery with an ID seen within `dedupe_ttl` changes nothing. Without a `dedupe_ttl`, rouse remembers every ID. A delivery without one is always evaluated, and a repeat of the stored state wakes no one, so an alert that fires, resolves and fires again wakes each time. An `hmac-sha256` signature covers the body and not the `delivery_header`, so a captured delivery replayed under a fresh header ID is evaluated again. When the signed payload carries an ID, use `delivery_field` instead.

With `fold: true`, a delivery for a subject that a watch polls makes the watch poll now, and the watch reports the change. The delivery waits until that watch succeeds in a poll that started after it, and is then dropped without a trace in the route. A watch added later does not count. If the watch is unwatched, retires, is rate limited or backs off after errors before that, the route evaluates the delivery as if it had just arrived. The same goes for a delivery that arrives while the watch is rate limited or backing off, and the watch may then report the same change once it polls again. Turning `fold` off has the route evaluate its waiting deliveries at the next start, before any new one. Removing the route drops them. `rouse status` counts the deliveries that wait.

A route whose `delivery_header` is `X-GitHub-Delivery` takes deliveries of up to 25 MB (25,000,000 bytes), which is GitHub's documented limit, unless `max_body_bytes` is set on the route or for the daemon. No other body has a limit by default. A delivery is held in memory while it is read, and while a request without a well-formed signature is refused before that, an `hmac-sha256` signature can only be checked once all of the body has arrived, so set `max_body_bytes` on such a route if strangers can reach it. A larger body gets a `413`. GitHub gives up on a delivery after 10 seconds, so `hook_read_timeout` has the same default. The API has no limit on how long a request takes, as long as the client keeps sending or reading: one that stalls for 30 seconds is disconnected.

A shutdown stops polls and deliveries at once and lets HTTP requests under way finish. Without a `shutdown_timeout`, how long that may take is up to whoever stops the daemon, such as systemd's `TimeoutStopSec`. A second `SIGTERM` or `SIGINT` ends it at once.

rouse keeps history until the config says otherwise. With `retention`, delivered, dead and dropped outbox rows, unreferenced events, retired API watches (completed or expired), dead snapshots for retired watches, and idle webhook route snapshots are pruned once older than that. It takes Go durations like `720h` or `<N>d`, and `off`, `0s`, or `0` for the default. With `max_db_bytes`, the oldest events and their settled wakes go, whatever their age, until the database uses no more than that. SQLite reuses the space it frees and does not shrink the file, so what counts is the part in use. If that is still over the limit with no history left, rouse logs a warning. Both apply every `prune_interval`. Active watches, config watches, actively reminded webhook route subjects, and pending or delivering outbox rows and their events are never pruned.

### Failed deliveries

A failed delivery is retried until it succeeds, fails permanently, or reaches a limit. No limit is set by default. These keys work on every target, and under `inline_webhooks` for all inline webhooks together:

| Key | Default | Meaning |
|---|---|---|
| `timeout` | none | how long one attempt may take |
| `max_attempts` | no limit | the wake is dead after this many failed attempts |
| `retry_deadline` | none | the wake is dead once its next attempt would come longer than this after it was queued |
| `backoff_base` | `1s` | the wait after the first failure, which doubles with each further one |
| `backoff_max` | `5m` | the longest wait |
| `concurrency` | no limit | how many deliveries may be in flight at once |

Each wait is cut by a random amount of up to half, so that wakes which failed together do not all return together. When a webhook refuses a wake with a `Retry-After` header, in seconds or as a date, the next attempt waits at least that long, however long it is. With a `retry_deadline` that ends sooner, the wake is dead at once.

Every wake gets at least one attempt, also when it waited past its `retry_deadline` behind an earlier one. The same goes for one that `rouse outbox retry` makes due after its deadline.

A wake that is being retried holds back the later ones of the same watch or route subject to the same target, unless the target sets `coalesce`. So does an attempt that never ends. Set a `timeout` if a receiver can accept a connection and then hang, or a command can.

With no `concurrency`, a target gets as many deliveries at once as it has watches and route subjects with a wake due. Set `concurrency: 1` for a command that must not run twice at the same time. With a limit, that many hanging receivers hold up all others on the target, so give it a `timeout` too.

A command runs in its own process group. A timeout or a shutdown kills the whole group, so processes the command started end with it. When the command exits by itself, its exit code decides at once, and a process it left in the background keeps running, but can no longer write to the command's stdout and stderr.

rouse keeps up to 4 KiB of the error of the last attempt: the start of a webhook's answer, or the end of a command's output. `... [truncated]` marks where it cut.

Some failures cannot get better. rouse marks these wakes dead after one attempt and logs `level=ERROR msg="delivery failed" permanent=true` with `target`, `subject`, `event`, `watch_id`, and `exit_code` or `http_status`:

- **`exec`**: the command exits with a code from `permanent_exit_codes` or `unwatch_exit_codes`, each from 1 to 255. Both lists are empty by default, since rouse cannot know what a command means by its codes. Every other code, a signal and a timeout are retried. A wake is also dead at once if its command cannot be built: a template reads a field the wake lacks, or the OS refuses the arguments as too long. Give a wrapper script codes of its own, such as `65` (`EX_DATAERR`) and `67` (`EX_NOUSER`) from `sysexits.h`, and do not list `1`, which most programs use for any error. `ssh` passes on the remote command's code and exits with `255` when it cannot connect, so do not list `255` for an `ssh` command.
- **`webhook`**: the receiver answers `400`, `410`, `413`, `414`, `415` or `422`, which blame the request itself or say that the resource is gone for good. A `413` with a valid `Retry-After` is temporary and is retried. Every other status and a failed connection are retried. That includes `401`, `403` and `404`, which a receiver may answer while a token is rotated or a backend behind a proxy restarts.

An exit code from `unwatch_exit_codes` also says that the recipient is gone for good, such as a closed chat session. That is no fault if the wake comes from a watch that was added through the API and delivers nowhere else. rouse then marks the wake `dropped` instead of dead, logs the failure as `level=WARN`, and in the same transaction removes the watch as `rouse unwatch` does, so that it stops polling and queues no more wakes. A watch that has already completed or expired stays, and its wake is dropped too. Wakes the watch had already queued are still tried, and are dropped the same way. The wake is dead, and any watch behind it stays, if it comes from a route, from a watch the config declares, or from one that also delivers to a second target or webhook.

`rouse outbox --status dead` lists dead wakes and `--status dropped` the dropped ones. `rouse outbox retry <id>` makes a dead, dropped or waiting one due now and counts its attempts from zero. It does not move its `retry_deadline`, which still counts from when the wake was queued: past it, the wake gets one attempt and is dead again if that fails. Later wakes for the same subject keep their own wait, also with `coalesce`. Dead and dropped wakes are otherwise kept for `retention`.

### Health

`GET /healthz` answers `{"ok":true}` while the daemon serves. It says nothing about targets, because restarting rouse does not mend them and the endpoint needs no token. To notice failing deliveries, read `delivery` in `GET /api/v1/status` or `rouse status --json`:

| Field | Meaning |
|---|---|
| `retrying` | wakes that have failed at least once and are still to be delivered or given up, also while an attempt runs |
| `oldest_retrying_at` | when the oldest of them was queued; absent without any |
| `max_retrying_attempts` | the most attempts any of them has had |
| `last_dead_at` | when a wake last went dead, which a dropped one never does; absent once no dead wake is kept |

`outbox` in the same response counts all wakes by status. A probe can alert once `oldest_retrying_at` is further back than its receivers may be away, and on a recent `last_dead_at`, which stops by itself where the `dead` count stays up until `retention` passes.

To notice GitHub REST API rate-limit pauses or low remaining quota, read `rate_limit` in `GET /api/v1/status` or `rouse status --json`:

| Field | Meaning |
|---|---|
| `paused` | `true` while GitHub polling is paused for a primary or secondary rate limit |
| `rate_limited_until` | when the active pause lifts; absent when not paused |
| `limit` | observed `X-RateLimit-Limit`; absent when unknown |
| `remaining` | lowest observed `X-RateLimit-Remaining`; absent when unknown so `0` unambiguously means spent |
| `used` | observed `X-RateLimit-Used`, or `limit - remaining` when GitHub omits it; absent when unknown |
| `reset_at` | observed `X-RateLimit-Reset`; absent when unknown |
| `updated_at` | when the rate-limit state was last updated; absent before observed |

GitHub counts some core endpoints in separate windows with their own reset times. `limit`, `remaining`, `used` and `reset_at` describe the window with the least remaining, and a window no longer counts once it resets. They are absent until a response reports a window that has yet to reset.

Same-token `http.json` watches targeting core REST endpoints under `github_api_url` share the same GitHub REST quota and pause window (while keeping their own per-watch conditional-GET caches). Transitions into a rate-limit pause log one `level=WARN msg="github rate limit paused"` line, and recovery logs one `level=INFO msg="github rate limit resumed"` line, rather than spamming per watch.

### HTTP API authentication (`api_tokens` and `api_token_env`)

Over TCP (`listen`), `/api/v1/*` requires `Authorization: Bearer <token>` (case-insensitive `Bearer` scheme followed by one or more ASCII spaces per RFC 9110 / RFC 6750). Because `1*SP` separator parsing consumes all ASCII spaces between `Bearer` and the credential, Bearer tokens cannot begin with an ASCII space; a legacy `api_token_env` value with a leading space is rejected at startup (trim or rotate it before upgrading). `api_token_env` (default `ROUSE_TOKEN`) is optional when `api_tokens` is configured; if neither `api_tokens` nor the env var named by `api_token_env` is set, HTTP API requests fail with `403 Forbidden`. Over the Unix socket, filesystem permissions control access.

`api_tokens` defines named, individually revocable client principals:

- `name` (required): unique principal identifier, in valid UTF-8 without whitespace or control characters, such as `ci-runner`, `alice@example.com`, `bot:watchbot` or `org/service`. The name `legacy` (case-insensitive) is reserved for requests authenticated via `api_token_env`.
- `token_file` or `token_env` (mutually exclusive, one required):
  - `token_file`: absolute path to a regular secret file (follows symlinks, such as systemd credentials or secret-manager mounts; trailing `\r`/`\n` trimmed).
  - `token_env`: environment variable name holding the token.
- `revoked` (optional boolean, default `false`): keeps the principal's token digest registered as explicitly revoked so requests using it are rejected with `reason=revoked_token`.

All `api_tokens` entries are validated fail-closed at startup before the database is opened: invalid or duplicate principal names, duplicate token values across named principals, unset/empty env vars, missing/non-regular/empty token files, and tokens containing whitespace or control characters prevent startup. The daemon's in-memory token registry retains only SHA-256 digests (source environment variables and secret files remain managed by the OS/operator), and incoming bearer tokens are compared in constant time across all configured digests without early exit. Raw tokens and `Authorization` header values are never included in errors, HTTP responses, or logs.

**Precedence and attribution:**

1. Active named principal in `api_tokens`: accepted and attributed to that principal's `name`.
2. Revoked named principal in `api_tokens` (`revoked: true`): rejected with `401 Unauthorized` (`reason=revoked_token`, `principal=<name>`), even if the same token is also configured as the legacy token.
3. Legacy token from `api_token_env` (when set): accepted and attributed to `principal=legacy`.
4. Missing, malformed, duplicate `Authorization` headers, or unrecognized token: rejected with a uniform `401 Unauthorized` response (`bad or missing bearer token`) and logged with `reason=missing_token` or `reason=invalid_token`.

Authenticated HTTP API requests log `api request` with `principal`, `method`, `path`, and `status`. A watch that the daemon refuses because its source cannot be read also logs `watch refused` with its `subject` and the reason in `err`. A failed poll of a registered watch, which includes the first one of a watch added with `no_verify` or in `rouse.yaml`, logs `poll failed`.

**Phased migration from a single shared token:**

Clients can migrate one by one without rotating every client at once. Config updates take effect on a normal daemon restart (the exclusive SQLite lock prevents overlapping daemon instances):

1. Keep `api_token_env` (e.g. `ROUSE_TOKEN`) set on the daemon while adding per-client entries under `api_tokens` in `rouse.yaml`, then restart `rouse`.
2. Update each client's `ROUSE_TOKEN` to its dedicated token and verify `api request` logs attribute traffic to that client's `principal` rather than `legacy`.
3. Once no `principal=legacy` traffic remains, unset the legacy token on the daemon and restart.

**Revoking a single client:** set `revoked: true` on that entry (useful during dual-mode migration or to retain `revoked_token` audit attribution) or remove the entry from `api_tokens`, then restart `rouse`. Other clients continue working unaffected.

## Wake envelope

The summary names the keys of a changed map: `+` added, `-` removed, `~` changed, as in `prs changed (+#45, ~#12)` or `checks changed (~lint)`. For `github.repo` comments, it names the affected issues or pull requests and the authors, as in `comments changed (#2351 by alice, #2352 by bot[bot])`. It is as long as the change makes it. The full maps and lists ride in `state` and `before`.

`exec` targets get the envelope on stdin as one JSON line, and `ROUSE_EVENT_ID`, `ROUSE_SUBJECT`, `ROUSE_WATCH_ID`, `ROUSE_REF`, `ROUSE_ROUTE`, `ROUSE_TARGET`, `ROUSE_KIND`, `ROUSE_SUMMARY`, `ROUSE_COUNT`, and `ROUSE_ARG_<KEY>` in the environment, plus [`TRACEPARENT`](#tracing). Linux limits one variable to 128 KiB with 4 KiB pages. A longer value ends in `... [truncated]` in the environment, and is whole on stdin. So does the summary in a command's arguments, when one of them would be longer than that or when all of them and the environment are more than the OS takes. Then rouse shortens the summary until the command starts. Any other value that is too long fails the wake. The program, `command[0]`, is literal. Other argv elements are Go templates over the envelope, such as `{{.Args.to}}` or `{{.Subject}}`. Adding a watch or route runs them on its args, and fails if they read an arg it lacks on the path those args take. Read an optional arg with `index`, as in `{{with index .Args "quiet"}}-q{{end}}`. Put `--` before an operand that comes from the outside, so it cannot read as a flag. `webhook` targets and per-watch webhook callbacks send a deterministic `Idempotency-Key` header (`rouse:<watch_id|route>:<event_id>:<target>`), `X-Rouse-Event`, `X-Rouse-Kind`, plus `X-Rouse-Watch-ID` and `X-Rouse-Ref` when non-empty, and [`traceparent`](#tracing), alongside the JSON body (the canonical envelope by default, or the rendered `--webhook-body` / `--webhook-expire-body`). A redirect counts as a failed delivery, and errors never quote the target's URL query or credentials.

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

When a live watch fails permanently (HTTP 404, 410, 401 after token refresh, or non-rate-limit 403) or its transient poll failures reach `outage_after`, rouse emits one wake with `"kind": "error"`, an `"error"` field carrying the redacted poll error, and summary `"<subject>: poll error: <redacted error>"`. `outage_after` is a number of failures in a row (default `5`), or a duration such as `10m`, counted from the start of the first one. Polling then backs off exponentially, up to `poll_backoff_max` (default `1h`) or the watch's interval if that is longer, without sending further error wakes until a subsequent poll succeeds, which resets the failure count and restores normal polling. Rate-limit responses (`429` or rate-limit `403`) defer polling for as long as the source asks, without triggering an error wake.

## Tracing

rouse carries [W3C Trace Context](https://www.w3.org/TR/trace-context-1/) from the request behind a wake to the target that receives it, and logs each hop. Nothing needs configuring.

- **In**: every `POST` and `DELETE` request, to `/hooks/<name>` or the API, may carry a `traceparent` header. A missing, repeated or malformed one never fails the request. rouse then starts a new trace. Wakes that no request made (a poll, an expired watch, a failing one) start their own.
- **Stored**: the trace commits in the same transaction as the event, so it survives restarts and retries. A delivery that waits with `fold` keeps its trace too. If the route takes the delivery back, its wake continues the trace. Otherwise each watch it nudged continues it in the wake of the next poll that starts after the delivery and succeeds. After several deliveries, that is the newest one's trace. A poll already under way when the delivery arrives may see the change first. rouse cannot tell what caused it, so that wake stays in the trace the poll began with, and the delivery's trace may end at its `folded` ingress.
- **Out**: each attempt at a `webhook` target sends `traceparent: 00-<trace_id>-<span_id>-<flags>`, and each attempt at an `exec` target sets `TRACEPARENT` to the same. The span is the attempt itself. The flags are `01` when the caller set the sampled bit or the trace is new, and `00` otherwise. The other bits are reserved, so rouse clears them. This replaces a `traceparent` header that a target or watch configures, and `signature_header` cannot be `traceparent`. rouse does not carry `tracestate`.

`rouse serve` writes one JSON object per hop to stderr, each on a line of its own between the lines of its text log:

```json
{"event":"trace.span","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","span_id":"b7ad6b7169203331","parent_id":"00f067aa0ba902b7","op":"rouse.deliver","status":"ok","duration_ms":41.207,"http_status":200}
```

| Op | Parent | Duration | Outcomes |
|---|---|---|---|
| `rouse.ingress` | the caller's span, the folded delivery's, or none | the request, or the poll or expiry behind the wake | `enqueued`, `folded`, `duplicate`, `suppressed` |
| `rouse.queue` | the ingress | from the commit to the start of this attempt, earlier attempts included | `coalesced`, `dead`, `dropped` |
| `rouse.deliver` | the queue wait | the attempt | `retry`, `dead`, `dropped`, `released` |

`parent_id` is `""` at the root. `status` is `ok` or `error`. `http_status` is there only when an HTTP response was: the one rouse sent for a request, or the one a webhook answered with. `outcome` is there when the status does not say it all. A request that wakes no one still logs its ingress, as `duplicate` (a delivery ID seen before) or `suppressed` (no change, or one the policy keeps silent). A poll logs only when it queues a wake.

Every attempt logs a queue wait and a delivery. A coalesced delivery belongs to the trace of its newest wake. Each earlier wake ends its own trace with one `rouse.queue` span once the group is delivered (`coalesced`), or the wake dies (`dead`) or is dropped (`dropped`). The last is no fault, so both spans of a dropped wake have the status `ok`. A wake whose target is gone from the config ends the same way, as `dead`. `released` is an attempt that a shutdown cut short, which runs again at the next start. Wakes queued by a rouse without tracing get a new trace at each attempt.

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

[`spec/RouseCore.tla`](../spec/RouseCore.tla) models the engine, outbox, dedupe with TTL expiry, dead letters and completion. [`spec/RouseWatch.tla`](../spec/RouseWatch.tla) models one watch's polls, expiry, cancellation and deliveries across shutdowns and crashes. TLC and Spock check both, and Spock checks traces of the real store and worker against them. See [`spec/README.md`](../spec/README.md) for how to run them.

---
name: rouse
description: Wait on a GitHub PR, issue, workflow run or whole repository, or any JSON endpoint, without polling. Use when you would otherwise run `gh pr checks --watch`, default `gh run watch` (3s polling), loop on `sleep`, or check back later on CI, reviews, merges, new issues or a deploy. Registers a watch in one command; rouse wakes you when the state changes.
---

# rouse

rouse is a daemon that watches things for you and wakes you when they change. Avoid `gh pr checks --watch`, default `gh run watch` (3s polling), and `sleep` loops, and do not keep polling once a watch is registered. When the session can be woken, use `rouse watch pr` for PRs and `rouse watch run` for post-merge or non-PR workflow runs; if waiting inline, use `gh event listen` for GitHub PRs or at most one `gh run watch --interval 60` for a non-PR run.

## Watch a pull request

```sh
rouse watch pr owner/repo#123 --target <target> --arg <key>=<value> --once-done
```

- `--target` names a target from the user's rouse config (`rouse status` lists them). Ask the user if none fits.
- `--arg` passes what the target needs to reach you, such as `--arg session=orca_session_id:<uuid>` for an Orca target. The watch fails at once if the target needs an arg you left out.
- `--once-done` stops the watch after the PR merges or closes. If it already has, you are woken once right away.

The command prints the watch ID and exits:

```
w_3f9a1c2e5b7d4f6a8c0e2b4d6f8a1c3e watching github.pr:owner/repo#123 -> orca every 60s
```

You are woken when `checks_state` changes (pending, success, failure, or `action_required` when a maintainer must approve CI on a fork PR), on a new push, on a merge conflict, on a review that approves, requests changes or is dismissed, on merge or close, and on new comments. One check finishing while `checks_state` stays the same does not wake you. Every new comment wakes you, unless `--max-noisy-wakes N` or the user's config caps that between those other changes. Review-bot acks never wake you if the user's config filters them.

## Tune what wakes you

- `--ignore 'checks.key~^workflow:Clean obsolete'` drops a check that always fails, such as an upstream workflow that cannot start on fork PRs. It drops out of `checks_state` too. `--ignore 'checks.key=lint'` matches one name exactly.
- `--ignore` works on any list or map field. A map entry matches on `key` or `value`, and a list item on a path into it, such as `--ignore 'comments.author~\[bot\]$'`.
- `--quiet ""` wakes you on every check that finishes, not only when `checks_state` moves. `--noisy` and `--quiet` replace the kind's defaults, and `""` means none.

## Watch a repository

```sh
rouse watch repo owner/repo --target <target> --arg <key>=<value>
```

You are woken on a new, closed or relabeled issue; a new pull request, a push, a draft flip, a merge or a close; and when CI on the default branch or a release starts or stops failing (`workflows_state`). Comments and reviews wake you too, unless `--max-noisy-wakes N` or the user's config caps that between those changes. The wake summary names the issue or pull request, such as `prs changed (+#45, ~#12)`.

Activity from your own GitHub account wakes you too. That can be what you want, for example when another agent works under the same login. To filter it out, add any of these:

- `--ignore 'comments.author=<your-login>'` and `--ignore 'reviews.author=<your-login>'` drop your own comments and reviews. However many you post, they never push an older comment from someone else out of the watch.
- `--ignore 'prs.value.author=<your-login>'` drops your own pull requests.

Your labels and pushes still wake you, since issues and pull requests name no actor.

A repository never finishes, so `--once-done` is refused. Use `rouse unwatch <id>`, or `--complete-when` on a field such as `workflows_state=success`.

## Other things to watch

```sh
rouse watch issue owner/repo#45 --target <target> --once-done
rouse watch run owner/repo#987654321 --target <target> --once-done
rouse watch http https://ci.example.com/api/build/77 --field status=build.status --target <target> --complete-when status=passed,failed
```

## Bounded lifetimes, webhook callbacks, and `--ref`

- Bound any watch with `--ttl <duration>` or `--expires-at <RFC3339>` (mutually exclusive). When it expires before completing, rouse stops polling immediately and delivers a `kind: "expired"` event.
- Deliver to a per-watch HTTP callback URL using an operator-configured `type: webhook` target (`url` or `url_prefix` in `rouse.yaml`) via `--webhook-target <name>` (with `--webhook-url <url>` matching `url_prefix`, optional `--webhook-method <POST|PUT|PATCH>`, non-secret `--webhook-header 'K: V'`, and `--webhook-body <json>` / `--webhook-expire-body <json>` supporting `{{delivery_id}}`, `{{event_id}}`, `{{watch_id}}`, `{{ref}}`, `{{subject}}`, `{{kind}}`, `{{summary}}`, `{{at}}`). Standalone `--webhook-url` without `--webhook-target` requires `inline_webhooks.allowed_url_prefixes` in `rouse.yaml` and never carries API-supplied credential refs.
- Tag watches with `--ref <key>` (`external_ref` in `WatchSpec`, `ref` in `Watch`/`Envelope`) for lookup (`rouse list --ref <key>`) and idempotent cancellation (`rouse unwatch --ref <key> --json` exits 0 with `cancelled: 0` if already absent or retired).

## When you are woken

The wake carries a one-line summary, such as `github.pr:owner/repo#123: checks_state pending -> failure`, and may carry the full state as JSON. If it does not, `rouse events --subject <subject> --json` shows it.

If your session closes for good, a wake for it can fail in a way that the user's config takes to mean that you are gone. rouse then drops the wake and removes the watch. If a watch you added is missing from `rouse list`, `rouse outbox --status dropped` shows the wake that failed.

## Housekeeping

```sh
rouse list [--status S] [--ref <key>]  # your watches (active|completed|expired; --json for JSON)
rouse show <id>               # inspect a single watch (--json for JSON)
rouse update <id> --interval <dur>  # change an active API watch's poll interval in place
rouse events --subject github.pr:owner/repo#123
rouse unwatch <id> [--if-exists]
rouse status                  # targets, and how many wakes are retrying, dead or dropped
rouse outbox --status dead    # wakes that were given up on; `rouse outbox retry <id>` sends one again
rouse unwatch --ref <key>     # idempotently cancel all active watches with <key>
```

If a command fails with "cannot reach the rouse daemon", read the rest of the error. It names the endpoint and the cause, such as a missing socket, a permission error, a refused connection or a network timeout. The daemon may not be running, or `ROUSE_SOCKET` or `ROUSE_URL` may point to the wrong place. A 401 means the daemon answered but refused `ROUSE_TOKEN`. Report the failure you found, and do not fall back to polling in a loop.

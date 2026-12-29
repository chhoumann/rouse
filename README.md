<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/hero-light.png">
    <img alt="rouse. Wake agents on state transitions, not polls. Seven polls answer 304, the eighth answers 200, checks go from pending to failure, and the agent wakes." src="docs/assets/hero-light.png" width="100%">
  </picture>
</p>

rouse is a small self-hosted daemon that watches pull requests, workflow runs, JSON endpoints and webhooks, and wakes your coding agent only when the state changes.

## Quickstart

```sh
go install github.com/chhoumann/rouse/cmd/rouse@latest
echo 'targets: {log: {type: exec, command: [tee, -a, wakes.jsonl]}}' > rouse.yaml
rouse serve --config rouse.yaml
```

rouse reads your GitHub token from `GITHUB_TOKEN`, `GH_TOKEN` or `gh auth token`. A fine-grained token also needs the `Contents: read` permission to watch a whole repository. In another terminal, watch a pull request until it merges or closes:

```sh
rouse watch pr owner/repo#123 --target log --once-done
```

Each wake is now one line of JSON in `wakes.jsonl`. Swap `tee` for the command that messages your agent, or use a [webhook target](#targets).

## Why rouse exists

An agent that opens a pull request has to find out what CI said. The usual answer is `gh pr checks --watch`, default `gh run watch` (3s polling), or a loop around `sleep 60`. All have the same problems:

- **The turn stays open.** The agent holds a terminal and a context window for the whole build.
- **Polls are not news.** Most checks find nothing new, and the agent reads every one.
- **Noise looks like signal.** A bot comment or one finished job gets the same attention as a failed build.

With rouse, the agent registers a watch (`rouse watch pr`, or `rouse watch run` for post-merge and non-PR workflow runs) and ends its turn. The daemon does the polling, compares each result with the last one it stored, and sends a wake when a field you care about moves. If a session must wait inline, use `gh event listen` for GitHub PRs or at most one `gh run watch --interval 60` for a non-PR run.

## How it works

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/architecture-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/architecture-light.png">
    <img alt="Eight polls of a pull request, six of them 304. A passing lint check is stored without a wake. checks_state moves from pending to failure and causes one wake. Snapshot, event, outbox row and delivery ID commit in one SQLite transaction. Delivery to exec or webhook happens after the commit." src="docs/assets/architecture-light.png" width="100%">
  </picture>
</p>

Every field has a class, and the class decides who gets woken. For a pull request:

- **Substantive** fields always wake: `checks_state`, `head_sha`, `mergeable_state`, `reviews`, `state`.
- **Noisy** fields wake too, and `--max-noisy-wakes` can cap how often between substantive changes: `comments`.
- **Quiet** fields never wake alone. They ride along with the next wake: `checks`.

You can move any field with `--noisy` and `--quiet`, and drop a bot or a broken check with `--ignore`.

## What a wake looks like

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/specimen-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/specimen-light.png">
    <img alt="The command rouse watch pr acme/service#482 --target agent --once-done prints a watch ID and exits. Later a signed POST arrives with changed, before and state fields showing checks_state going from pending to failure." src="docs/assets/specimen-light.png" width="100%">
  </picture>
</p>

This is a recorded delivery to a webhook target, with the body indented and shortened to fit. An `exec` target gets the same JSON on stdin. The [envelope reference](docs/reference.md#wake-envelope) lists every field.

## Commands

| Command | Wakes when |
|---|---|
| `rouse watch pr owner/repo#123` | checks pass or fail, a push, a conflict, a review, a merge |
| `rouse watch run owner/repo#<run id>` | the workflow run completes |
| `rouse watch issue owner/repo#45` | state, labels or assignees change |
| `rouse watch repo owner/repo` | issues or pull requests change, or CI on the default branch breaks |
| `rouse watch http <url> --field name=path` | a field you name changes |

Every watch needs `--target <name>` or a webhook option. These flags cover most cases:

- `--once-done` stops after the terminal state, such as a merged pull request.
- `--complete-when status=healthy` stops at a value you pick.
- `--ttl 30m` expires the watch, and sends one last wake to say so.
- `--ignore 'comments.author~\[bot\]$'` drops matching items before the comparison.
- `--ref deploy-1182` tags a watch. `rouse unwatch --ref deploy-1182` cancels it later.

To see what the daemon knows, use `rouse list`, `rouse show <id>`, `rouse events`, `rouse outbox` and `rouse status`. Add `--json` to any of them. The [CLI reference](docs/reference.md#cli) has the rest.

## Targets

rouse reads the file you pass to `--config`, or `~/.rouse/rouse.yaml`. A target is a command to run or a URL to post to:

```yaml
targets:
  agent:
    type: exec
    command: [notify-agent, --to, "{{.Args.to}}", --, "{{.Summary}}"]
    coalesce: true              # a backlog arrives as one wake
  bot:
    type: webhook
    url: https://hooks.acme.dev/wake
    secret_env: WAKE_SECRET     # adds X-Rouse-Signature: sha256=<hex>
```

`exec` runs no shell. Watches fill in `{{.Args.to}}` with `--arg to=<value>`.

## Inbound webhooks

rouse also receives webhooks, checks their signature, and treats each one as an observation. A repeated delivery ID changes nothing, and an alert that keeps firing wakes once:

```yaml
listen: 127.0.0.1:7979
routes:                         # served at POST /hooks/alerts
  - name: alerts
    auth: {type: hmac-sha256, header: X-Signature, prefix: "sha256=", secret_env: ALERT_SECRET}
    delivery_field: id
    subject: "{{.rule}}:{{.host}}"
    fields: {status: status, value: value}
    targets: [bot]
    policy: {noisy: [value], max_noisy_wakes: 0}
```

The [config reference](docs/reference.md#config) covers policies, declarative watches, retention and remote access.

## Teach your agent

[`skills/rouse/SKILL.md`](skills/rouse/SKILL.md) tells a coding agent to register a watch and stop, where it would otherwise poll. For Claude Code:

```sh
mkdir -p ~/.claude/skills/rouse
curl -fsSL https://raw.githubusercontent.com/chhoumann/rouse/main/skills/rouse/SKILL.md \
  -o ~/.claude/skills/rouse/SKILL.md
```

## Guarantees

- Snapshot, event, delivery ID and outbox rows commit in one SQLite transaction. A crash leaves all of them or none.
- Delivery is at least once. A crash at the wrong moment can repeat a wake, so dedupe on `event_id`.
- Each subject reaches each target in order. A slow target never holds up another.
- A failed delivery is retried for about 18 hours. One that cannot succeed, such as one answered with 400 or 410, or an exit code you list, is marked dead at once. If the code says that the recipient is gone, such as a closed chat, the wake is dropped and its watch removed.
- A watch that keeps failing sends one `error` wake, then backs off until the source recovers.

[TLA+ models](spec/README.md) of the engine, outbox, dedupe and watch lifecycle are checked with TLC and Spock, and the [test suite](docs/reference.md#verification) runs the daemon against a fake GitHub API.

## Install

rouse is one static Go binary with SQLite built in. It runs on Linux and macOS, on amd64 and arm64. Download it from [Releases](https://github.com/chhoumann/rouse/releases) and check it against `SHA256SUMS`:

```sh
V=$(basename "$(curl -fsSLo /dev/null -w '%{url_effective}' https://github.com/chhoumann/rouse/releases/latest)")
OS=$(uname -s | tr '[:upper:]' '[:lower:]')
ARCH=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/')
F=rouse_${V}_${OS}_${ARCH}.tar.gz
curl -fsSLO "https://github.com/chhoumann/rouse/releases/download/$V/$F"
curl -fsSL "https://github.com/chhoumann/rouse/releases/download/$V/SHA256SUMS" \
  | grep " $F\$" | shasum -a 256 -c
tar -xzf "$F" rouse
sudo install rouse /usr/local/bin/
```

Or build it with Go 1.26 or later, as in the quickstart.

More configs: [a fork pull request](examples/github-fork-pr.yaml), [a whole repository](examples/github-repo.yaml), [Prometheus Alertmanager](examples/alertmanager-alerts.yaml), [a systemd unit](examples/systemd/rouse.service).

## License

[MIT](LICENSE)

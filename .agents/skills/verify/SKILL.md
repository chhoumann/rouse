---
name: verify
description: Verify a change to the rouse repo end to end. Use before opening or merging a PR here, or to see a change work in the real binary. Not for using rouse to watch a PR (that is the rouse skill).
---

# Verify a rouse change

Run both from the repo root.

## End to end, a few seconds

```sh
go test -race -count=1 -v -run '^TestBinary' ./cmd/rouse
```

It builds the real binary, starts `rouse serve`, registers watches with the CLI against a fake GitHub and a fake JSON endpoint, changes them, and reads the wakes that a command and a webhook receive. It needs no network, token or running daemon. Success is `--- PASS` for `TestBinarySmoke` and `TestBinaryWatchPrimitives`. `no tests to run` or a `SKIP` proves nothing.

## Everything CI tests, about a minute on 4 CPUs

```sh
go vet ./... && go test -race -count=1 ./...
```

Keep the normal temp folder: the store and daemon tests need the real disk. A new test there starts with `t.Parallel()` unless it changes the environment or other process-wide state.

If you changed `spec/`, the polling or the outbox, also run `./spec/check-spock.sh`.

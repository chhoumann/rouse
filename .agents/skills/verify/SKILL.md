---
name: verify
description: Verify a change to the rouse repo end to end. Use before opening or merging a PR here, or to see a change work in the real binary. Not for using rouse to watch a PR (that is the rouse skill).
---

# Verify a rouse change

```sh
go vet ./... && go test -race -count=1 ./...
```

This includes the end-to-end `TestBinary*` tests in `./cmd/rouse`. They build the real binary, start `rouse serve`, register watches with the CLI against a fake GitHub and a fake JSON endpoint, change them, and read the wakes that a command and a webhook receive. They need no network, token or running daemon.

Keep the normal temp folder: the store and daemon tests need the real disk.

While iterating, you can run only the end-to-end tests with `go test -race -count=1 -v -run '^TestBinary' ./cmd/rouse`.

If you changed `spec/`, the polling or the outbox, also run `./spec/check-spock.sh`.

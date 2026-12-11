# rouse

Self-hosted transition watcher and inbound webhook router for AI coding agents.

Built around four generic primitives: pull/push sources, a pure transition engine with substantive-vs-noisy wake budgets, a transactional SQLite outbox, and thin `exec`/`webhook` targets.

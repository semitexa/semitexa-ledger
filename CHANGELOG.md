# Changelog

Changes to `semitexa/ledger` that a consuming application can notice. Sections are
`## <version> — <date>` (newest first); `## Unreleased` collects changes until the
next release tag. This file is machine-read by `update:changelog` and the OS
"What's new" surface — keep entries short and operator-facing.

## 2026.12.09.0110 — 2026-12-09

### Fixed
- NATS queue: a job that ran longer than the ack wait (5 minutes) was delivered
  again while it still ran, and ran twice. A running job now tells JetStream it
  is in progress every third of the ack wait, on a short connection of its own,
  so it keeps its delivery while it runs. Best effort, and the queue stays
  at-least-once: a job in a coroutine that never yields (pure CPU, a blocking
  call Swoole does not hook), or a single blocking call in `queue:work` longer
  than the ack wait, sends nothing meanwhile and can still be redelivered.
  Requires `semitexa/orm` 2026.12.08.0801.

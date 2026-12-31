# Changelog

Changes to `semitexa/ledger` that a consuming application can notice. Sections are
`## <version> — <date>` (newest first); `## Unreleased` collects changes until the
next release tag. This file is machine-read by `update:changelog` and the OS
"What's new" surface — keep entries short and operator-facing.

## 2026.12.31.0130 — 2026-12-31

### Fixed
- NATS queue: a consumer made again could pass jobs over where the clock of the NATS server had been set back meanwhile. It starts at the number of a job now and not at a time. Of several workers that start together one says in the log that it made the consumer, not each.

## 2026.12.30.0435 — 2026-12-30

### Fixed
- NATS queue: when only the consumer of a queue was deleted and its stream
  stayed, the consumer made again ran every job the stream keeps (14 days of
  them) once more. A worker now notes in the stream, on `$position.<queue>`, how
  far the queue has been worked off: about every ten seconds while it works, and
  when it stops. A consumer that is made goes on from there; the log says after
  which job, and how many come after it. Those of them that were finished run
  again: since the note, and after a job that failed or waits, as nothing past
  it is noted. A queue whose own name begins with `$position.` is refused.

## 2026.12.28.2123 — 2026-12-28

### Fixed
- NATS queue: after its stream was lost (a NATS container made anew without its
  data, a stream deleted by hand) every job published failed after 10 seconds,
  and `queue:work` got no job, until both were restarted. The next job published
  makes the stream again, and the worker its consumer. The jobs that were in the
  lost stream are lost with it: give NATS a volume to keep them.
- Events between nodes: a stream made again after a loss is read from its first
  event. A node read on from the position it had in the lost one and skipped the
  events before it.

## 2026.12.27.0436 — 2026-12-27

### Fixed
- Two requests of one worker that queued an event or a job through NATS at the
  same moment stopped that worker: both read one connection, the read of the
  second was refused and tried again without a pause, and `swoole.log` grew by
  hundreds of megabytes a minute. The coroutines of a worker now use the
  connection one after another; one that waits longer than 5 seconds for it gets
  a `ConnectionBusyException`, as it gets any other failure to publish.
- A worker whose NATS took longer than a second to answer did nothing else until
  the answer came or the time was up. The other requests now go on meanwhile. A
  command that another node answers (`CommandBus::sendAndWait()`) is asked on a
  connection of its own, closed after the answer.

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

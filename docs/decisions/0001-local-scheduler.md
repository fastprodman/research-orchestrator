# ADR 0001 — Local scheduler and snapshot persistence

Date: 2026-12-20. Status: accepted.

The initial system coordinates independent, bounded research projects on one computer. It must survive interruptions and support concurrent work with predictable orchestration.

Use a provider-neutral, single-writer scheduler, a project-level JSON state snapshot and separate derived artifacts. Workers execute turns concurrently but submit checkpoint and completion events to the scheduler. Use platform file locks to prevent concurrent writers to the same data directory. Queue CLI controls as files. Write snapshots using synced temporary files and retain prior snapshots.

A relational database would enable richer querying and multi-writer transactions, at the cost of a new dependency and migration burden. A distributed task broker would add operational complexity without a current multi-machine requirement. The selected design provides inspectable state and simple recovery; storing full snapshots increases disk consumption with task count. The current bounded research scale makes that acceptable. Revisit persistence if large datasets or high-frequency scheduling make snapshot I/O material.

Independent review identified crash ambiguity, partial creation, Windows file-sharing and control consistency risks. The implementation uses pre-launch reservations, staging, rename retry, history and checkpoint acknowledgement to address them.

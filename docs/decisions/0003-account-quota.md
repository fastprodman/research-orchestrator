# ADR 0003 — Persistent account quota governance

Date 2026-12-21. Status accepted.

The installed Codex 0.179.0 protocol exposes account identity, ordinary-usage permission, used percentage, reset epoch and window duration. The actual read-only account query confirmed the 300-minute and 10,080-minute account buckets. Token counts are unsuitable as a conversion to weekly allowance because the provider supplies no guaranteed mapping from tokens to subscription utilization.

Use the account-wide weekly meter as the daily accounting unit. Persist the last reliable sample, account fingerprint, local date, daily consumption and completed daily totals. Each positive weekly-meter increase counts towards the daily budget, including increases from other users of the account. At local midnight, assign unobserved positive changes to the new day. On weekly reset charge the maximum unknown old-window tail plus new usage. A first observation charges existing weekly utilization to that day. This deliberately favors conservative accounting when the controller cannot establish earlier consumption.

Govern one persistent data root per account with a single writer. Independent short and weekly ceilings and the daily budget constrain concurrency. A configurable per-turn percentage-point reserve limits admission and triggers deterministic interruption when capacity falls. Invalid, stale, inconsistent or denied telemetry closes admission. The controller monitors even while its workers are active and resumes when fresh telemetry permits. The provider subscription is the sole supported Codex billing route.

Delayed and rounded percentages, unknown cost of an active turn, activity from other clients and unknown reset-tail consumption make strict percentage enforcement impossible. The reserve is a configurable heuristic. The ledger may overcount after missing observations or initial setup, and actual use can exceed a target between observations. Do not equate reported daily spend to exact billed usage. Other data roots or independent controllers cannot share the same lock or accounting ledger.

Protocol reference [Codex App Server](https://learn.chatgpt.com/docs/app-server).

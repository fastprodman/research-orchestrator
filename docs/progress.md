# Implementation progress

## Current state — 2026-12-21

The local Go engine is implemented and the core research loop has executed successfully against the installed Codex App Server 0.179.0 with the user's ChatGPT subscription. Configuration, orchestration, storage and provider boundaries are documented in [architecture](architecture.md).

## Incremental roadmap and delivery

| Milestone | Status | Deliverables |
|---|---|---|
| 1. Technical investigation | Complete | Installed protocol/schema investigation, account/usage and tool-isolation findings, [ADRs](decisions/README.md) |
| 2. Local foundation | Complete | Go module, project configuration, single-writer snapshots, history, lock and CLI |
| 3. Autonomous research | Complete | Planning, dependency graph validation, concurrent research, review, termination conditions, checkpoint recovery |
| 4. Subscription integration | Complete | App Server adapter, account/usage checks, quota admission, standard tier, inherited-tool suppression, bounded reconnection |
| 5. Operator intervention and outputs | Complete | Durable controls, categorized human requests, CSV/JSON/Markdown dataset export and conclusion artifacts |
| 6. Validation and operational hardening | Core validated | Offline suite, independent review, Windows CLI and live three-turn smoke test |
| 7. Additional runtime and project tool integrations | Pending future scope | Explicit tool capability policy, isolated local tool execution, credential broker, alternative provider adapter |

## Validation evidence

- Installed Codex CLI 0.179.0 generated protocol bindings, strict configuration and non-billable initialization were checked.
- Actual CLI login status confirmed ChatGPT authentication. A live subscription quota read initially reported 37% usage in the short window and 6% in the longer window.
- An initial live planning attempt received a 401 from the API endpoint because an explicit base URL override displaced subscription routing. No generation completed. The override was removed and effective API URL overrides are now rejected. The failed attempt was preserved in the smoke data.
- The corrected live project completed exactly three turns (planner, researcher and reviewer), each using low reasoning effort with a 60% utilization threshold. The conclusion was the Go 1.24 release date with the official Go source URL. State and task/conclusion artifacts are retained in `.cache/live-smoke/projects/go-release-retry/` in this workspace.
- The tester independently exercised configuration, Windows lock and persistence, controls, fake concurrent agents, quota pausing/resumption, decision validation, checkpoints and simulated App Server responses. The reviewer identified integration and recovery issues that were addressed during implementation.
- After the live smoke, categorized requests, dataset schemas and persisted quota monitoring were added and validated offline. Final `go test -count=1 -timeout=90s ./...`, `go vet ./...`, and a Windows CLI build passed. No additional generation was launched for these extensions.
- The final built executable successfully performed a non-billable authenticated quota query using the completed configuration. It reported ordinary usage allowed, 55% in the short window and 9% in the longer window. The readings include all activity on the account during development.
- Git metadata was unavailable in the supplied workspace, so validation was based on direct file inspection, tests, build and execution rather than a repository diff or commit.

## Remaining limitations

- The App Server protocol is experimental and installed-version-specific. Revalidate generated schemas and the smoke loop after provider upgrades.
- The initial supported tool is native hosted web search. External tools, credentials and permission enforcement for arbitrary local execution require a dedicated capability boundary. The CLI currently records external credential availability and operator decisions.
- Real network-disconnection and process-crash scenarios are verified through simulated runtime/state tests. Ambiguous histories require operator inspection, and execution restarts are explicit when a previously issued turn cannot be safely reconciled.
- Subscription thresholds are soft admission limits shared with other clients. The server provides no atomic quota reservation, and credit auto reload must be disabled by the operator.
- The native specialist configuration remains staged in `codex-setup/`. The current development session used named specialist assignments. Project-scoped activation is independent of the application and requires the optional [setup instructions](../README.md).

## Next development step

Run additional representative multi-project research configurations with real workload limits, then introduce narrowly scoped project tool adapters and more detailed datasets/input workflows. Preserve the existing runtime interface so an additional provider can be integrated without changing scheduling logic.

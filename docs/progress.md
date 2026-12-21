# Implementation progress

## Current state — 2026-12-21

The local Go engine supports both configurable web research and brokered empirical research. The original core loop executed successfully against Codex App Server 0.179.0 with the user's ChatGPT subscription. The extended lifecycle is validated by an empirical integration exercise with real external data and scripted provider responses. Configuration, orchestration, storage and provider boundaries are documented in [architecture](architecture.md).

## Incremental roadmap and delivery

| Milestone | Status | Deliverables |
|---|---|---|
| 1. Technical investigation | Complete | Installed protocol/schema investigation, account/usage and tool-isolation findings, [ADRs](decisions/README.md) |
| 2. Local foundation | Complete | Go module, project configuration, single-writer snapshots, history, lock and CLI |
| 3. Autonomous research | Complete | Planning, dependency graph validation, concurrent research, review, termination conditions, checkpoint recovery |
| 4. Subscription integration | Complete | App Server adapter, account/usage checks, quota admission, standard tier, inherited-tool suppression, bounded reconnection |
| 5. Operator intervention and outputs | Complete | Durable controls, categorized human requests, CSV/JSON/Markdown dataset export and conclusion artifacts |
| 6. Validation and operational hardening | Core validated | Offline suite, independent review, Windows CLI and live three-turn smoke test |
| 7. Account quota governance | Implemented and tested | Independent window ceilings, weekly-point daily budget, IANA timezone, ledger persistence, active interruption and automatic admission |
| 8. Empirical tools and human dependencies | Implemented and tested | Fixed HTTPS acquisition, DPAPI credential provisioning, numerical interpreter, files, source grants and durable outputs |
| 9. Research quality and recovery | Implemented and tested | Hypothesis assessments, independent numerical verification, alternative paths, duplicate/stagnation checks, bounded correction and interruption recovery |
| 10. Empirical operational validation | Core validated | Public data acquisition, numerical replication, multiple review iterations, simulated quota interruption, restart and permission intervention |

## Validation evidence

- Installed Codex CLI 0.179.0 generated protocol bindings, strict configuration and non-billable initialization were checked.
- Actual CLI login status confirmed ChatGPT authentication. A live subscription quota read initially reported 37% usage in the short window and 6% in the longer window.
- An initial live planning attempt received a 401 from the API endpoint because an explicit base URL override displaced subscription routing. No generation completed. The override was removed and effective API URL overrides are now rejected. The failed attempt was preserved in the smoke data.
- The corrected live project completed exactly three turns (planner, researcher and reviewer), each using low reasoning effort with a 60% utilization threshold. The conclusion was the Go 1.24 release date with the official Go source URL. State and task/conclusion artifacts are retained in `.cache/live-smoke/projects/go-release-retry/` in this workspace.
- The tester independently exercised configuration, Windows lock and persistence, controls, fake concurrent agents, quota pausing/resumption, decision validation, checkpoints and simulated App Server responses. The reviewer identified integration and recovery issues that were addressed during implementation.
- After the live smoke, categorized requests, dataset schemas and persisted quota monitoring were added and validated offline. Final `go test -count=1 -timeout=90s ./...`, `go vet ./...`, and a Windows CLI build passed. No additional generation was launched for these extensions.
- The final built executable successfully performed a non-billable authenticated quota query using the completed configuration. It reported ordinary usage allowed, 55% in the short window and 9% in the longer window. The readings include all activity on the account during development.
- Git metadata was unavailable in the supplied workspace, so validation was based on direct file inspection, tests, build and execution rather than a repository diff or commit.

## Empirical extension validation — 2026-12-21

- Regenerated installed App Server 0.179.0 TypeScript protocol definitions and checked account rate-limit, identity and turn interruption fields against the official guide. A read-only authenticated CLI usage query confirmed the 300-minute and 10,080-minute Codex quota windows. At observation, ordinary usage was allowed, short-window usage was 68%, and weekly usage was 19%. The conservative first-observation daily ledger charged 19 points for that day, exceeding the default five-point budget. No model generation was launched for the extension validation.
- Ran the empirical integration test with real HTTPS retrieval of the public Iris CSV. The exercise used actual local numerical execution, persistent state and permission controls, with scripted agent decisions and simulated quota telemetry. It completed nine simulated turns across multiple iterations, paused for operator permission, interrupted a running research turn, restarted the controller, and resumed to completion. The direct mean was 5.843333333333333, while independently computed sum and count were 876.5 and 150. The conclusion was limited to the supplied sample. The external source was fetched once.
- Preserved the empirical dataset, independent computations, manifests, conclusion and checkpoint history under `.cache/empirical-validation-final/projects/exercise/`. The repeatable test is `TestEmpiricalRecovery` in `internal/engine/empirical_test.go`. Use `RESEARCH_LIVE_DATA=1` for actual retrieval and `RESEARCH_EVIDENCE_ROOT` to retain results.
- Independent package tests covered weekly resets, daily reset and DST, fail-closed quota telemetry, encrypted credential provisioning, authenticated TLS fixtures, unsafe source rejection, numerical correctness, immutable dataset persistence, stale control replay, alternative paths and evidence validation. An independent reviewer identified recovery, provenance, restart and admission defects that were addressed in integration.
- Final validation passed `go test ./... -count=1 -timeout=90s`, `go vet ./...`, and `go build -o .cache/research-orchestrator.exe ./cmd/research-orchestrator`. The built CLI read the persisted completed empirical project and account policy successfully.
- Git metadata is now available. The final implementation was reviewed through the combined tracked diff, new-file inspection and tests.

## Remaining limitations

- The App Server protocol is experimental and installed-version-specific. Revalidate generated schemas and the smoke loop after provider upgrades.
- Empirical tools support a bounded numerical language and fixed public HTTPS GET endpoints with CSV/JSON responses and optional bearer authentication. Arbitrary code, private-network sources, general HTTP methods and dedicated statistical packages require additional isolated adapters. Persistent credential provisioning is Windows-specific, with process environment provisioning available elsewhere.
- The new structured empirical model loop is validated with scripted provider responses. Actual subscription generation of an empirical project and live quota interruption remain unverified. Ambiguous provider histories require operator inspection. Real network-disconnection and process-crash recovery are covered by simulated runtime/state tests.
- Subscription thresholds target percentage-based usage with a configurable reserve. Delayed or rounded telemetry and concurrent external account activity prevent exact hard caps. Unknown consumption around first observation, midnight and weekly resets is conservatively attributed and may close admission early. Use a single persistent account data root and disable credit auto reload.
- Quality checks enforce structural evidence provenance, distinct executed programs and matching input digests. Scientific validity and meaningful difference between numerical methods require reviewer judgment. Duplication and stagnation detection are limited to deterministic content comparisons.
- The native specialist configuration remains staged in `codex-setup/`. The current development session used named specialist assignments. Project-scoped activation is independent of the application and requires the optional [setup instructions](../README.md).

## Next development step

Once fresh quota allows generation, validate the empirical schemas and interruption behavior with the live provider on a bounded project. Extend the tool broker only where specific research workloads require additional isolated capabilities.

# Research Orchestrator

A local, general-purpose autonomous research orchestration engine written in Go. It plans, executes and reviews configurable research projects using your existing ChatGPT subscription through Codex App Server.

## Run a research project

Requires Go 1.24 or newer and Codex CLI 0.179.0 (the tested App Server version). Make sure the CLI is signed in to ChatGPT. The adapter checks the account type and subscription usage before launching turns. For the desktop installation it can discover the Codex executable, or you can pass its full path with `--codex`.

```powershell
go build -o research-orchestrator.exe ./cmd/research-orchestrator
.\research-orchestrator.exe usage
.\research-orchestrator.exe create district-heating examples/research.json
.\research-orchestrator.exe run --concurrency 1 --confirm-auto-reload-disabled
```

Check that automatic purchase of Codex credits is disabled in your ChatGPT account before passing the confirmation flag. The default global concurrency is one. The example uses a 70% usage threshold and bounded turns. Choose models and effort available to your account when creating your own configuration.

Use the same data root for all projects managed on the account. The default is `data` in the current directory. The global `--data PATH` and `--codex PATH` flags precede the command.

### Monitor and control

```powershell
.\research-orchestrator.exe status
.\research-orchestrator.exe status district-heating
.\research-orchestrator.exe usage
.\research-orchestrator.exe pause district-heating
.\research-orchestrator.exe resume district-heating
.\research-orchestrator.exe results district-heating
```

Run status and control commands in another terminal. Pause interrupts active work and closes admission for the project. Ctrl+C stops the scheduler and retains session checkpoints. Run again to reconcile saved attempts. The controller waits for unresolved operator requests while independent work proceeds. `run --once` performs one dispatch wave and exits. `configure PROJECT CONFIG.json` updates a project when the scheduler is stopped and retains its previous evidence and execution history. Create a separate project for a substantially different research objective.

When a task requests human input, use `answer PROJECT TASK INPUT_FILE` with non-secret information or a decision in a text file. Use `file PROJECT TASK PATH` for CSV, JSON or Markdown files up to 8 MiB. Numerical inputs are limited to 2 MiB. For bearer-token sources on Windows, pipe the token from your secret manager into `provision PROJECT SOURCE`. This encrypts it with current-user DPAPI and binds its lookup to the configured project, source and URL. Alternatively, supply the operator-configured environment variable to the controller process using your secret manager. After provisioning, use `credential PROJECT TASK available` or `unavailable`. For permission requests, use `permission PROJECT TASK allow` or `deny`. Approval grants access only to the fixed configured source for that task. Denial lets the agent investigate alternatives. Use `retry PROJECT TASK` to reconcile a blocked execution. If a persisted turn cannot be safely reconciled, inspect its provider history before using `restart PROJECT TASK`. Completed tool outputs are retained across model restarts.

Research artifacts and conclusions are stored under `data/projects/PROJECT/artifacts`. Agent-provided CSV, JSON and Markdown datasets are saved as independently accessible files under `artifacts/datasets/TASK/attempt-N`. Canonical state and prior snapshots preserve task progress and session identifiers. Use a private local data directory and retain it across restarts.

### Configuration

Start from [examples/research.json](examples/research.json). Specify the objective, methodology, termination criteria, planner/reviewer role names, role instructions/model/effort, web search mode, task/turn/concurrency limits, usage threshold and task timeout. The planner and reviewer propose tasks in a validated dependency graph, with findings retained as source-referenced text.

Native web search supports cached, live or disabled modes. The initial Codex adapter disables filesystem-capable tools, inherited MCP/connectors, hooks, plugins and nested agents to protect local state and credentials. Other runtime and tool adapters can be implemented through the provider interface.

### Account-wide quota policy

```powershell
.\research-orchestrator.exe policy examples/account-policy.json
.\research-orchestrator.exe policy
.\research-orchestrator.exe usage
.\research-orchestrator.exe status
```

The default account policy permits up to 90% in each provider window and targets a daily budget of five percentage points of total weekly allowance. Daily reset uses Europe/Riga local midnight. The account ledger includes changes from other clients. Set the policy while the controller is stopped. Existing project usage thresholds additionally restrict admission.

The controller polls during active work at most 30 seconds apart, plus the time needed to obtain a response, and refreshes after completed work. It limits concurrency using configurable headroom (`reserve_percent` per active turn) and interrupts work when quota headroom shrinks. Fresh reliable telemetry is required for resumption. Use one persistent data root and one scheduler for the account.

On the first observation, existing weekly usage is conservatively charged to the current day because earlier daily attribution is unknown. A weekly reset charges the maximum unobserved tail of the old weekly window plus new usage. Crossing midnight attributes unobserved increases to the new day. These choices may pause work for the remainder of a day. Percentage rounding, telemetry lag, concurrent activity outside the controller, and the absence of an atomic provider reservation prevent an exact hard spending guarantee. Select headroom appropriate to the workload. Standard subscription routing is required.

### Empirical research

```powershell
.\research-orchestrator.exe create iris examples/empirical.json
.\research-orchestrator.exe run --concurrency 1 --confirm-auto-reload-disabled
```

Enable `tools.compute` for a deterministic numerical interpreter and configure `tools.sources` by name with an HTTPS URL, `format` (CSV or JSON), optional `credential_env` and optional `require_permission`. Agents select the fixed source ID, a named artifact from a completed dependency, and a bounded numerical program. The broker performs read-only GET requests to public addresses with TLS verification, rejects redirects and bounds the response. Set credential names only for trusted source endpoints.

Programs use JSON objects containing optional `rows` for synthetic observations, `path` for nested JSON arrays, `filter`, `map` expressions and statistical `aggregate` declarations. For example, on a CSV containing a numeric `value` column, use `{"aggregate":{"average":{"op":"mean","expr":"value"},"variance":{"op":"variance","expr":"value"}}}`. The interpreter supports arithmetic, mathematical functions, filters and statistical aggregates. It has no filesystem, shell or network capability. Results include raw datasets, computed rows, statistics and SHA-256 provenance manifests. The model receives bounded previews and can request further calculations on the full artifact.

Configure named `quality.hypotheses`, a distinct `verifier_role`, and `require_experiment` for empirical projects. The controller checks that supported or refuted hypotheses cite completed research and independent verification tasks. Empirical verification requires executed numerical results from distinct programs with matching input digests. Insufficient-evidence reviews identify unresolved hypotheses and gaps. Duplicate proposal and stagnation detection use deterministic comparisons. The reviewer evaluates the scientific significance of evidence and whether the two methods genuinely test the hypothesis.

Large text and artifact bytes are deduplicated in `projects/PROJECT/blobs`. Keep that directory with the project's state and history when making backups. Derived dataset files remain directly accessible.

### Validate

```powershell
go test ./...
go vet ./...
```

Automated tests use fake agents and simulated App Server responses. They require no subscription usage. See [implementation progress](docs/progress.md) for verified live checks and outstanding work.

To repeat the empirical integration exercise with actual public data acquisition, use:

```powershell
$env:RESEARCH_LIVE_DATA = '1'
go test ./internal/engine -run '^TestEmpiricalRecovery$' -count=1 -v
```

The test uses the real numerical interpreter, persistence and operator controls with scripted model responses and quota events. Set `RESEARCH_EVIDENCE_ROOT` to a new directory to retain the resulting project and artifacts.

## Development team

| Role | Model ID | Reasoning effort |
| --- | --- | --- |
| Technical lead (main session) | `gpt-6.3-astra` | `medium` |
| Developer | `gpt-6.2-sol` | `medium` |
| Reviewer | `gpt-6.2-sol` | `high` |
| Researcher | `gpt-6-luna` | `high` |
| Tester | `gpt-6.2-sol` | `medium` |

Native Codex agents are limited to three concurrent spawned threads, excluding the lead. The development workflow is defined in [AGENTS.md](AGENTS.md).

## Activate the optional development-team configuration

The initial setup session could not write files under `.codex/` because the workspace sandbox denied access. The validated configuration is staged in `codex-setup/`. Run the following in a regular PowerShell terminal from the project directory to install it:

```powershell
Copy-Item -LiteralPath 'codex-setup\config.toml' -Destination '.codex\config.toml'
Copy-Item -LiteralPath 'codex-setup\agents' -Destination '.codex' -Recurse
```

The resulting `.codex/config.toml` and `.codex/agents/*.toml` are the native project-scoped configuration. After verifying the installation, the staging directory can be removed.

## Launch the technical lead

Open this directory as a local project in the Codex desktop app, trust the project if prompted, and start a fresh session. Select GPT-6.3 Astra with Medium reasoning if the client prompts for model settings. The main session follows `AGENTS.md` and discovers the four project agents.

Alternatively, run from the project root using the CLI:

```powershell
codex --strict-config --cd .
```

If the executable is missing from PATH, the verified installed binary can be launched directly:

```powershell
& "$env:USERPROFILE\.codex\packages\app-server-daemon\releases\0.179.0-x86_64-pc-windows-msvc\bin\codex.exe" --strict-config --cd .
```

To check discovery, ask the technical lead to report the project-specific agents and their configured models and reasoning levels. Use `/subagents` in the CLI to inspect spawned threads when delegation begins.

## Validation

Verified on 2026-12-20 against Codex CLI 0.179.0. All five staged TOML files parsed successfully using the installed Codex app server. The main configuration settings passed strict startup validation. All requested model IDs and reasoning levels are advertised by the installed model catalog. No substitutions were needed. Project loading and live agent discovery remain pending installation and project trust.

References: [Codex subagents](https://learn.chatgpt.com/docs/agent-configuration/subagents), [Configuration reference](https://learn.chatgpt.com/docs/config-file/config-reference), [Config basics](https://learn.chatgpt.com/docs/config-file/config-basic), [AGENTS.md](https://learn.chatgpt.com/docs/agent-configuration/agents-md), [OpenAI model catalog](https://developers.openai.com/api/docs/models).

## Project documentation

- [Objectives](docs/objectives.md)
- [Architecture](docs/architecture.md)
- [Implementation progress](docs/progress.md)
- [Architectural decisions](docs/decisions/README.md)

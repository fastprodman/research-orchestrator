# Architecture

The Go executable owns project execution, local storage and the runtime connection. The provider interface separates research scheduling from Codex App Server.

| Component | Responsibility |
|---|---|
| `cmd/research-orchestrator` | CLI, operator commands, signal handling, bounded runtime reconnection |
| `internal/model` | Configuration, task/project states, provider requests and results |
| `internal/engine` | Planning/research/review lifecycle, deterministic scheduling, graph validation, limits, quota admission, checkpoint processing |
| `internal/store` | Project snapshots, history, derived artifacts, control commands and OS-held writer lock |
| `internal/codex` | JSONL RPC, ChatGPT authentication guard, subscription windows, turn launch, reconciliation and interruption |

```mermaid
flowchart TD
    CLI[CLI] --> S[Local store]
    CLI --> E[Single scheduler]
    E --> S
    E --> R[Runtime interface]
    R --> C[Codex App Server]
    C --> Q[ChatGPT quota and agent turns]
    S --> A[Research artifacts]
```

## Research lifecycle

A project starts with a planner turn. Planner and reviewer outputs use a strict decision schema. Research agents return structured findings or a human-input request. The scheduler checks role existence, unique safe identifiers, dependencies, cycles, execution budgets and permissible actions before applying proposals. Research tasks can run concurrently once dependencies are satisfied. Completed findings are passed to reviewers and downstream dependent agents as untrusted evidence. A reviewer can propose another research wave, conclude, report insufficient evidence or ask a question.

The scheduler owns all state mutations. Workers receive a copy of their task and return a result. Session checkpoints enter the scheduler through an acknowledged channel. A failed checkpoint cancels execution rather than permitting an untracked turn. Independent work continues while a task waits for non-secret operator input.

Global and project limits bound concurrently running tasks. Task and turn budgets include orchestration roles. A new execution reserves a turn durably before dispatch. Reconciliation of a saved thread does not reserve a second turn or require new-generation quota.

## Storage and controls

Use one data directory per managed account:

```text
data/
  orchestrator.lock
  usage.json
  projects/
    example/
      state.json
      history/
      controls/
      artifacts/
        orchestrator-plan.json
        evidence-task.json
        datasets/
          evidence-task/
            attempt-1/
              evidence.csv
        conclusion.md
```

The single scheduler holds an OS file lock for its lifetime. Configuration writes also acquire the lock. Read-only status queries can run concurrently. Operator controls are written as complete files and consumed by the scheduler at its scheduling boundary. Pause closes admission for the affected project while already-issued turns drain.

Snapshots are written via synced temporary files followed by replacement. Prior state snapshots are retained in history for audit/recovery. Task artifacts are derived from canonical state, with operator input omitted. Agent-produced datasets support validated JSON, CSV and Markdown content and safe names. Dataset paths include the originating attempt. The most recent quota observation is persisted for status monitoring. A project is created in a staging directory and moved into place only after initial state and artifact directory are written. Filesystem-level durability during a machine power loss depends on the filesystem and OS. Treat the state directory as private user data, back it up, and avoid shared/network filesystems for coordination.

Human requests have categories for information, decisions, credential availability and permission. Credential responses are limited to availability status, and permission responses to allow or deny. The engine's fixed capability policy remains enforced. Prior research results, artifacts and answers are retained when a blocked task receives a response.

## Codex integration

Verified against the installed 0.179.0 protocol. The runtime starts a local stdio server with the standard service tier and forced ChatGPT authentication. It strips inherited secret-bearing environment variables and disables shell, browser, computer use, plugins, hooks, nested agents, inherited project instruction discovery and MCP servers. The effective configuration and account type are checked before research. Native hosted web search is configured per project.

The stable read-only sandbox does not provide portable restricted-read path enforcement by itself on every platform. Local command and filesystem-capable model tools are disabled. The engine passes explicit task context and writes artifacts itself. The control directory and state files are not model tools or prompt inputs.

Account quota queries use `ordinaryUsageAllowed` and available primary/secondary windows. Missing, stale, invalid or denied usage prevents new work. Positive purchased-credit balances also prevent admission. Usage is shared with other Codex clients and there is no atomic quota reservation, so configured thresholds provide headroom for in-flight work. The CLI requires explicit confirmation that credit auto reload is disabled.

Thread IDs are checkpointed before turn start. Turn IDs are checkpointed once returned. On a lost response, reconcile persisted thread turns using a deterministic client user message ID. The adapter never starts another turn on an existing thread. A terminal result can be recovered without a model call. Ambiguous history is blocked for inspection and explicit restart. The CLI retries fatal transport interruptions with a bounded delay, retaining durable state.

## Provider extensions

Implement `engine.Runtime` for alternative runtimes. Support usage admission, structured results, cancellation and acknowledged session checkpoints. Provider-specific authentication, billing policies, tools and recovery remain inside the adapter. Future tool support should use explicit per-project allowlists and narrowly scoped execution capabilities, with secrets supplied through an external credential mechanism.

See [ADR 0001](decisions/0001-local-scheduler.md) and [ADR 0002](decisions/0002-codex-runtime.md).

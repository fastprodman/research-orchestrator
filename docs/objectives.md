# Project objectives

The approved source of requirements is [OBJECTIVE.md](../OBJECTIVE.md).

Deliver a reusable, locally operated Go research platform with independent project configurations and a provider-neutral scheduler. Initially use the installed Codex App Server and an existing ChatGPT subscription.

## Functional requirements

- Iterate through planning, dependency-aware research and independent review. Store evidence, uncertainty, source references and conclusions. Validate proposed state changes and terminate with a justified outcome, insufficient evidence, blocker or configured limit.
- Run concurrent agents and independent projects. Configure roles, models, effort, instructions, methodology, research tools, termination criteria and limits.
- Use actual account allocation windows. Coordinate global and per-project concurrency, pause admission when ordinary usage is unavailable or thresholds are reached, and resume after fresh admissible readings. Do not select paid billing or purchase credits.
- Persist tasks, results, execution attempts, provider session IDs and human blockers. Reconcile saved executions before starting replacement work.
- Expose project configuration, activity, quota, pause/resume, human answers and results through a CLI.

## Acceptance

- A complete plan–research–review loop runs through the normal CLI with configurable objectives and evidence artifacts.
- Deterministic scheduling, proposal validation, quota gates, recovery paths, human intervention and persistence are covered by automated tests without requiring subscription usage.
- The real Codex installation is checked against its generated protocol and official documentation. Live generation requires a signed-in ChatGPT account, admissible quota and confirmation that auto reload is disabled.

## Empirical research and operational acceptance

- Govern all managed projects with independent short-window, weekly and daily account policies, persistent daily accounting, conservative quota monitoring and active interruption. The daily unit is a percentage point of weekly allowance and the default calendar timezone is Europe/Riga.
- Support operator-specified external HTTPS data sources, authenticated bearer-token requests, bounded numerical programs, statistics and independently reproducible experiments. The broker owns capability enforcement and credentials. Agents select configured sources and dependency artifacts.
- Persist information, file, decision, permission and credential requests and resume the affected tasks after resolution. Preserve completed acquisition and numerical outputs when a model turn is interrupted.
- Support structured hypotheses, evidence references, independent verification, alternatives, stagnation detection and justified conclusions. Termination remains bounded by task, turn, time and quota limits.
- Expose account policy, consumption, capacity, reset estimates, task state and interventions through the CLI. Keep dataset content and provenance independently accessible.
- Validate the end-to-end lifecycle with actual public data acquisition, numerical replication, simulated model/quota events and a controller restart. Use the actual provider subscription only when the configured budget permits.

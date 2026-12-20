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

## Initial scope

Native hosted web search is the first project-selectable tool. Shell execution, browser control, inherited MCP/connectors and plugin tools are disabled for the Codex adapter. Research findings include source provenance and may provide independently exportable JSON, CSV and Markdown datasets. Credentials are configured externally and agents can request their availability status. External tool integrations and credential brokers are follow-up capabilities.

# Research Orchestrator

A general-purpose autonomous research orchestration engine written in Go. The detailed project objective is pending.

## Development team

| Role | Model ID | Reasoning effort |
| --- | --- | --- |
| Technical lead (main session) | `gpt-6.3-astra` | `medium` |
| Developer | `gpt-6.2-sol` | `medium` |
| Reviewer | `gpt-6.2-sol` | `high` |
| Researcher | `gpt-6-luna` | `high` |
| Tester | `gpt-6.2-sol` | `medium` |

Native Codex agents are limited to three concurrent spawned threads, excluding the lead. The development workflow is defined in [AGENTS.md](AGENTS.md).

## Activate the project configuration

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

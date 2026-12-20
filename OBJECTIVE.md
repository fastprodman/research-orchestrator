# Autonomous Research Orchestrator

## Objective

Design and implement a general-purpose autonomous multi-agent research orchestrator in Go, initially using Codex App Server and my existing ChatGPT subscription.

The orchestrator must be research-agnostic, allowing independent research projects to be configured without modifying the engine's source code.

## Core requirements

### Autonomous research
- Iteratively plan research, execute tasks, evaluate findings, identify knowledge gaps and generate further tasks.
- Support configurable agent roles, models, reasoning effort and instructions.
- Support concurrent agents and dynamic task dependencies.
- Continue until a justified conclusion, insufficient evidence, human intervention or a configured execution limit is reached.
- Keep orchestration decisions deterministic and validate agent-proposed actions.

### Research projects
- Support multiple independent research projects.
- Define research objectives, methodology, agent instructions, tools and termination criteria through project-level configuration.
- Store research findings, evidence, datasets and conclusions as independently accessible artifacts.

### Usage management
- Monitor actual Codex subscription usage and applicable quota windows.
- Support configurable utilization thresholds and concurrency limits.
- Automatically throttle, pause and resume execution based on available quota.
- Coordinate usage across all managed projects.
- Never automatically purchase additional usage or switch to paid API billing.

### Persistence and recovery
- Persist orchestration state, tasks, agent sessions, blockers and execution history.
- Recover from process restarts, crashes, network failures and interrupted execution.
- Preserve research progress without unnecessarily repeating completed work.

### Human intervention
- Allow agents to request information, credentials, decisions or permissions.
- Persist unresolved requests and pause affected tasks.
- Resume execution when the requested input is provided.
- Handle credentials securely.

### Extensibility
- Keep the orchestration engine independent of research domains and AI providers.
- Support future integration with other agent runtimes, such as Claude Code.
- Allow project-specific tools and research workflows.

### User interface
- Provide a CLI for configuring, starting, monitoring, pausing and resuming research.
- Expose research progress, agent activity, usage, blockers and results.

## Engineering expectations

- Use idiomatic Go, secure defaults and minimal necessary dependencies.
- Prefer simplicity, reliability and maintainability over premature abstraction.
- Verify actual Codex App Server capabilities against official documentation and the installed version.
- Select appropriate architecture, persistence mechanisms and implementation patterns based on the requirements.
- Include automated tests, architecture documentation and operational instructions.
- Keep agents isolated from orchestration state, credentials and execution policies.

## Execution

Begin by investigating available technologies and designing the architecture. Document architectural decisions, technical limitations and an incremental implementation roadmap.

Then implement and validate the system incrementally, prioritizing a working end-to-end research loop before introducing advanced functionality.

Make reasonable engineering decisions independently. Ask for my input only when genuinely necessary.

The final result should be a reliable, locally operated, reusable autonomous research platform, not a solution tailored to any particular research topic.
# Research Orchestrator — development team

## Project context

This project is a general-purpose autonomous research orchestration engine written in Go. The approved objective and requirements are in `OBJECTIVE.md`. The current implementation and development roadmap are recorded in the project documentation.

At the start of each task, read `docs/objectives.md`, `docs/architecture.md`, `docs/progress.md`, and any relevant decisions in `docs/decisions/`.

## Technical lead (main session)

- Own requirements interpretation, architecture, planning, task assignment, integration, and final delivery. Resolve ambiguities with the user when they materially affect scope.
- Use native Codex subagents by their configured names: `developer`, `reviewer`, `researcher`, and `tester`. Delegate independent work when it improves speed or quality. Handle small tasks directly.
- Keep at most three subagents open concurrently. Close completed agents after collecting their results. Subagents report to the lead and do not delegate further.
- Give each assignment an objective, relevant context, file ownership, constraints, deliverables, and acceptance criteria. Share only the context required for the task.
- Parallelize independent tasks. Coordinate write scopes so each file has one writer at a time. Sequence dependent work and resolve cross-cutting changes centrally. Check the current diff before integration to preserve concurrent and user changes.
- Have the reviewer independently review significant architectural decisions and implementations. Delegate testing to the tester when independent validation adds value. Address material findings and recheck affected behavior before delivery.
- Review results and the combined diff, perform integration checks, and communicate the outcome, evidence, and unresolved limitations to the user.

## Subagents

- Follow your assigned role, scope, acceptance criteria, and the lead's architectural decisions. Request clarification from the lead for conflicts or scope changes.
- Edit only explicitly assigned files. Coordinate any additional file ownership with the lead and preserve existing changes.
- Return concise results: completed work or findings, file and source references, validation commands and outcomes, blockers, and recommendations. Avoid duplicating another agent's work or returning large raw logs.

## Durable project context

The lead keeps project documentation current at the end of meaningful work:

- `docs/objectives.md` — approved objectives, requirements, and unresolved questions.
- `docs/architecture.md` — agreed design, key boundaries, and interfaces.
- `docs/progress.md` — current state, completed work, validation, blockers, and next steps.
- `docs/decisions/` — significant architectural decisions and their rationale.

Update only relevant documents. Record verified progress and link to individual decisions where useful.

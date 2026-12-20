# ADR 0002 — Codex App Server, subscription admission and isolation

Date: 2026-12-20. Status: accepted.

Use a local Codex App Server stdio connection. The experimental protocol exposes authentication, usage windows, structured turn responses, thread history and interruption. Compared with launching a CLI process for each prompt, this enables shared subscription monitoring and session reconciliation. Keep protocol details within the Codex adapter.

Verify `account/read` identifies ChatGPT. Require a fresh `account/rateLimits/read` response admitting ordinary usage, finite window percentages and future resets. Apply configured thresholds before a new turn. Reject reported positive credit balances and require operator confirmation that auto reload is disabled. Never invoke paid billing, credit purchasing or reset-credit RPCs. The backend offers no atomic reservation across clients; allow conservative concurrency and threshold headroom.

Use structured output schemas for orchestration decisions and research outcomes, and independently validate them. Persist thread and turn IDs. If a response is lost, inspect the saved user-message client ID and turn status. Block if an existing attempt cannot be identified; an operator may explicitly restart.

Use standard service tier, disabled interactive approvals, read-only sandbox, restricted environment inheritance and disabled external/local agent capabilities. Discover and explicitly disable inherited MCP server entries; an empty map is insufficient due to configuration merging. Native hosted web search is the first supported project tool. Broader local tools require stronger portable isolation and explicit credential handling.

## Evidence

- [Official App Server guide](https://learn.chatgpt.com/docs/app-server)
- [Configuration reference](https://learn.chatgpt.com/docs/config-file/config-reference)
- [Permissions](https://learn.chatgpt.com/docs/permissions)
- [Windows sandbox](https://learn.chatgpt.com/docs/windows/windows-sandbox)
- [Web search](https://learn.chatgpt.com/docs/web-search)
- [ChatGPT credits and auto reload](https://help.openai.com/en/articles/12642688-chatgpt-rate-card-for-plus-pro-and-business)

Generated TypeScript bindings from installed CLI 0.179.0 were inspected. Non-billable initialization, configuration checks and real account rate-limit reads succeeded with the effective MCP overrides.

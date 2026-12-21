# ADR 0004 — Brokered empirical research and evidence validation

Date 2026-12-21. Status accepted.

The project requires reproducible calculations and authenticated acquisition while isolating orchestration policy and credentials. The installed read-only Codex sandbox alone does not provide portable fine-grained read isolation. A local Docker installation was present but its daemon was unavailable in the development environment.

Use a trusted Go broker with operator-configured public HTTPS GET sources and a bounded numerical interpreter. The interpreter supports expressions over numeric columns, synthetic data, filters, mapping and descriptive statistics, covariance and correlation. It cannot invoke filesystem, shell or network operations. Arbitrary Python, binary execution, complex simulation frameworks and general HTTP methods are outside this capability. Broader languages require an independently enforced isolation and resource boundary.

Bind credentials to configured source lookup and use the Windows current-user DPAPI facility for provisioning. Environment variables remain an option for process secret management. The broker attaches bearer credentials only to configured requests and checks responses for literal or common encoded reflections of the configured token. Trust the operator-selected endpoint and supply only suitably scoped credentials. Agents receive neither the secret nor a general network tool.

Checkpoint completed tool outputs before model analysis. Store raw observations, computed rows, statistics and provenance manifests with content digests. Compact snapshots through verified per-project content-addressed blobs and bound model context using previews. Preserve the legacy snapshot format on read. Existing histories remain available.

Hypothesis policies require completed evidence tasks and independent verification. Empirical policies validate distinct executed programs and matching input digests. These are structural checks. Scientific adequacy, statistical assumptions, confounding and interpretation remain part of the reviewer task. Normalized duplication and stagnation checks are limited to detectable content repetition.

References [App Server permissions](https://learn.chatgpt.com/docs/permissions) and [Windows DPAPI](https://learn.microsoft.com/en-us/windows/win32/api/dpapi/nf-dpapi-cryptprotectdata).

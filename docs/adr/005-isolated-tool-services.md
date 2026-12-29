# ADR-005: Dedicated Isolated Tool Services for Tool Isolation (D5)

- **Status**: Accepted
- **Date**: 2026-11-29

## Context
Giving LLM agents direct filesystem, git, or GitHub API credentials increases the blast radius of prompt-injection attacks where untrusted PR content tries to exfiltrate environment variables or invoke unauthorized tools.

## Decision
Agents have zero direct access to GitHub tokens, databases, or host filesystems. Context retrieval and static checks are mediated by two dedicated isolated tool services: `repo-reader` (read-only file/diff/blame slices) and `analysis` (sandboxed static analyzers).

## Consequences
- **Positive**: Combined with prompt-injection sanitization, adversarial injection success rate dropped from **83.3%** (baseline) to **0.0%** (12/12 adversarial PRs flagged, 0 unauthorized tool calls or secret leaks).
- **Negative**: Extra network hop per tool call and schema maintenance across service boundaries.
- **Small-Team Merge Note**: For a small team, `repo-reader` can be folded into an in-process read-only service client inside the Orchestrator, keeping only `analysis` isolated if running external analyzer binaries.

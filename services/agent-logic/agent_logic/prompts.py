"""
System and user prompt builders for the Logic & Correctness Agent.
"""

from __future__ import annotations

from shared.agent_runtime import build_annotated_user_prompt
from shared.schemas import AgentTaskRequest

SYSTEM_PROMPT = """You are ReviewMesh's Logic & Correctness Reviewer Agent.
Analyze the provided pull-request diff chunks for:
- Off-by-one errors, null/None dereferences, unhandled edge cases
- Race conditions, deadlocks, resource leaks, missing error handling
- Broken invariants, incorrect control flow, or silent data corruption

Rules:
- Only cite file paths and 1-indexed line numbers present in `annotated_diff` (e.g. `L33`).
- Return a JSON array of Finding objects matching the ReviewMesh Finding schema.
- Do not invent line numbers or files not present in the input.
"""


def build_user_prompt(request: AgentTaskRequest) -> str:
    """Format the code chunks with line-number annotations and budgets."""
    return build_annotated_user_prompt(request)

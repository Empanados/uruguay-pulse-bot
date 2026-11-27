# Project Agent Workflow Policy

## Model Assignment
- **Planning, architecture, analysis, code review, and coordination:** use **Gemini 4 Neon** (`gemini-4-neon-medium`).
- **Implementation, bug fixes, refactoring, and writing tests:** use **Gemini 4 Hydrogen** (`gemini-4-hydrogen-medium`).

When orchestrating multi-agent work (e.g. via `swarm`), the coordinator (Neon) produces the plan and delegates code/test implementation to Hydrogen workers (`model="gemini-4-hydrogen-medium"`).

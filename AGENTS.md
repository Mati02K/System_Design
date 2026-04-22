# AGENTS.md

## Scope

These instructions apply to all folders in this workspace. Each subfolder may contain a separate system design exercise, prototype, or learning project.

Keep these rules general. Do not add design-specific instructions here unless they apply to every project in the workspace.

## Coding Style

- Use clear, simple code over clever abstractions.
- Prefer small files and small functions with one obvious responsibility.
- Use `camelCase` for variable names, function names, method names, and JSON fields.
- Use `PascalCase` for classes, dataclasses, and typed models.
- Use `UPPER_SNAKE_CASE` for constants.
- Keep filenames lowercase with underscores when the language ecosystem commonly expects it, especially for Python files.
- Use explicit names over short abbreviations.
- Avoid hidden global state unless it is configuration or a constant.
- Add comments only when they explain non-obvious behavior, tradeoffs, or failure handling.
- Keep logs human-readable and action-oriented.

## Python Guidelines

- Use Python 3.
- Prefer the standard library unless an external package clearly improves the learning goal.
- Put reusable logic in helper modules instead of duplicating it across scripts.
- Use `if __name__ == "__main__":` for runnable scripts.
- Keep side effects near the application entry point.
- Use type hints for function signatures when practical.
- Use dataclasses for structured in-memory records when useful.
- Prefer JSONL for simple append-only local data files.
- Make scripts configurable with environment variables or command-line arguments instead of hardcoded machine-specific values.

## Docker Guidelines

- Dockerize runnable projects so they are easy to start on a fresh machine.
- Prefer `docker-compose.yml` when an exercise needs multiple processes, databases, queues, or supporting services.
- Include a `Dockerfile` for application code when the project has runtime dependencies.
- Keep Docker commands documented in the project README.
- Use environment variables for container configuration.
- Avoid machine-specific paths in Docker files.
- Keep generated data, logs, and local state in clearly named mounted folders when persistence is useful.
- Prefer simple, readable container setups over production-grade orchestration.

## Reliability Guidelines

- Make failure behavior explicit.
- Use idempotency keys when processing records or events.
- Write durable state before publishing completion events.
- Avoid silently dropping bad records.
- Prefer retry limits and dead-letter outputs over infinite retry loops.
- Log enough context to debug a failed record without dumping excessive data.

## Testing And Verification

- Add focused tests for shared logic and non-trivial behavior.
- Keep tests small and runnable from the command line.
- Prefer deterministic tests over tests that depend on network services.
- For scripts that depend on infrastructure, include a lightweight smoke test or documented manual run command.
- Before finishing a coding task, run the most relevant available checks.
- If a check cannot run because dependencies or services are unavailable, say that clearly in the final response.

## Documentation

- Keep each exercise folder self-contained.
- Each folder should have a `README.md` explaining:
  - the scenario
  - the architecture
  - how to run the code
  - how to test or verify behavior
  - what is intentionally simplified
- Prefer diagrams when they clarify flow or ownership.
- Keep terminology consistent inside each README.

## Change Discipline

- Keep changes scoped to the current request.
- Do not refactor unrelated exercises while working on one folder.
- Do not introduce production infrastructure unless it directly supports the current learning goal.
- Preserve existing user-written notes unless they are clearly outdated and part of the requested edit.

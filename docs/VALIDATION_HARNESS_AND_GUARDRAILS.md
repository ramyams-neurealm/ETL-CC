# ETL-CC Validation Harness and Guardrails

## Executive summary

ETL-CC uses an in-house Python validation harness and layered deterministic
checks to review generated Databricks PySpark before deployment. The harness
executes generated transformations and pytest tests against supplied or
synthetic inputs, checks their outputs, and compares results with a reference
plan. The repository does not show a dedicated third-party AI guardrails
framework.

## Harness

- **Target transformation:** `TargetPySparkExecutor` creates local Spark
  DataFrames using canonical source schemas, calls the generated `transform`,
  checks the returned target names and DataFrame types, and collects output
  rows. Execution occurs in a subprocess with a timeout and a filtered
  environment.
- **Generated unit tests:** `UnitTestExecutionAgent` runs pytest in a subprocess
  with a timeout and filtered environment. It checks literal DataFrame row and
  schema widths before execution and stores structured per-test results.
- **End-to-end validation:** `ValidationAgent` coordinates artifact/static
  checks, unit tests, synthetic-data validation, reference-plan execution,
  target execution, and output comparison. Deployment is gated on validation
  results.

## Guardrails

1. **Prompt and evidence constraints:** Conversion prompts require generated
   code to follow the canonical mapping and avoid inventing fields, rules, or
   I/O behavior.
2. **Output contracts:** AST-based checks validate Python syntax, the
   `transform` interface, target-field projections, parameters, and required
   artifacts. Configuration is checked as JSON and for prohibited credential
   keys.
3. **Static safety checks:** Before execution, validation checks generated
   artifacts for unsafe production patterns such as Spark session creation,
   direct source/target I/O, secret markers, and prohibited imports in tests.
4. **Critique and correctness checks:** Deterministic checks and a critique
   agent review generated artifacts. Synthetic scenarios, reference execution,
   and output comparison provide additional behavioral checks.
5. **Execution controls:** Harness subprocesses have timeouts and receive a
   filtered environment; tests and validation results are recorded for review.

## Security limitation

These controls are **not an OS-level sandbox**. Generated code is executed
under the validation worker's user account. Static checks and subprocess
isolation reduce risk but do not guarantee containment from the host or the
worker's permissions. Do not describe the harness as securely sandboxed.
Stronger isolation would require a separately designed and verified container
or equivalent operating-system boundary with restricted identity, filesystem,
network, and resource access.

## Implementation references

- `src/etl_cc/agents/validation_agent.py` — `StaticArtifactValidator`,
  `TargetPySparkExecutor`, and `ValidationAgent`
- `src/etl_cc/agents/unit_test_execution_agent.py` — pytest runner and
  preflight checks
- `src/etl_cc/agents/conversion_agent.py` — generation prompts and conversion
  output contracts
- `src/etl_cc/agents/critique_agent.py` — deterministic and LLM critique
- `docs/DEVELOPER_GUIDE.md` — validation flow and operational guidance

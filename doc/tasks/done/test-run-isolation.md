# Fresh test data for every run

**Completed on 2026-12-20.** See [Running tests](../../design/09-poc-and-testing.md#1-running-tests) for commands, setup and troubleshooting.

## Decision

A developer can change code and immediately rerun a suite, even after a previous run failed or stopped early. The unit suites need no shared services. Integration tests share one stack for the lifetime of a pytest session. Resetting all services between individual cases would repeat the build, migrations and seeding without addressing a requirement of this workflow.

Isolation between runs does not guarantee order independence within a run. Tests own the tasks and workers they create. A focused rerun starts fresh, so it cannot depend on state produced by an earlier case.

## Implementation

- The [Makefile](../../../Makefile) runs Go tests with `-count=1` and Python tests in a new process. Python filesystem tests use temporary workspaces.
- The [pytest session fixture](../../../tests/integration/conftest.py) owns setup and teardown for Make, the CLI and direct pytest invocations. Placing the reset here also protects focused runs that used to connect to the development stack.
- The [stack manager](../../../scripts/testenv.py) replaces test volumes, tokens, configuration and worker files. It checks database and queue seed counts before starting tests. [Configuration generation](../../../deploy/init.mjs) uses test-specific secrets and a short lease for recovery tests.
- The [demo](../../../examples/poc/demo.py) selects its credentials and workspace at configuration time. The [outage test](../../../tests/integration/test_outage.py) always targets the test Compose project.
- [CI](../../../.github/workflows/test.yml) runs regular and outage coverage together through `make test-fresh`.

## Verification

| Check | Observed result |
|---|---|
| Run `make test` twice | Go tests executed both times and all 37 Python SDK tests passed each time. |
| Seed the test stack, run the demo and leave a stale workspace file, then run `make test-integration` | The file disappeared, the empty-state checks passed, 13 tests passed and the separately enabled outage case was skipped. |
| Run `make test-fresh` after the regular suite | One seed for 14 passing cases, including NATS recovery. Teardown removed the test directory and volumes. |
| Leave a partial test environment file and rerun `make test-outage` | Fresh configuration replaced it and the outage case passed. |
| Run the [focused test command](../../design/09-poc-and-testing.md#focused-runs) alone | The concurrent wait and recovery case passed. Teardown removed the test directory and volumes. |
| Try cleanup during an active run | The checkout lock rejected cleanup. The active run continued. |
| Compare development containers before and after | The four development container IDs stayed the same. |

The lock is local to a checkout. Two checkouts using the same Docker daemon still share the `agentbus-test` project name. Run those suites sequentially.

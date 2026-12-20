"""Share one freshly seeded stack across the selected integration tests."""

import pytest


@pytest.fixture(scope="session", autouse=True)
def integration_stack():
    from scripts.testenv import fresh_stack

    with fresh_stack(), pytest.MonkeyPatch.context() as env:
        env.setenv("AGENTBUS_TEST_STACK", "1")
        yield

"""Every failure scenario of `scenarios.py`, run against the real services on the stand.

One test per scenario id. The scenario says what is broken and what must come back; `scenario_runner` does the
breaking and the checking.
"""

import pytest

import scenario_runner
import scenarios


@pytest.mark.parametrize("scenario", scenarios.failures(), ids=lambda scenario: scenario.id)
def test_failure_scenario(log_dir, scenario):
    scenario_runner.verify(scenario, scenario_runner.run(scenario, log_dir))

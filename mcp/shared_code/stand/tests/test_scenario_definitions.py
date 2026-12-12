"""The failure scenarios are defined consistently with what the runner can do; no stand is needed to know that."""

import limits
import pytest
import scenario_runner
import scenarios

pytestmark = pytest.mark.offline


def test_every_fault_a_scenario_may_name_has_an_applier_and_no_applier_is_unused():
    declared = {(dependency, how) for dependency, ways in scenarios.FAULTS.items() for how in ways}

    assert set(scenario_runner.APPLIERS) == declared


def test_scenario_ids_are_unique():
    ids = [scenario.id for scenario in scenarios.SCENARIOS]

    assert len(set(ids)) == len(ids)


def test_a_fault_the_runner_cannot_make_is_refused_at_definition():
    with pytest.raises(ValueError, match="unknown fault"):
        scenarios.Fault("jev", "melts")


def test_a_scenario_without_an_expectation_is_refused_at_definition():
    with pytest.raises(ValueError, match="expectation"):
        scenarios.Scenario("x", "x", "failure", "map_project_graph")


def test_the_jev_failure_graph_has_exactly_as_many_works_as_the_service_needs_failures_in_a_row():
    assert scenarios.JEV_FAILURE_LIMIT == limits.graph_mapping.CHOICE_FAILURE_LIMIT
    assert len(scenarios.failing_jev_graph()["works"]) == limits.graph_mapping.CHOICE_FAILURE_LIMIT

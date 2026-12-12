"""Shared bounds for test synchronization, independent of product deadlines."""

import math
import sys
from pathlib import Path

import pytest


def pytest_addoption(parser):
    parser.addoption("--test-wait-seconds", type=float, default=10)
    parser.addoption("--test-process-deadline-seconds", type=float, default=1)


def seconds_option(config, name):
    seconds = config.getoption(name)
    if not math.isfinite(seconds) or seconds <= 0:
        raise pytest.UsageError(f"{name} must be finite and positive")
    return seconds


@pytest.fixture(scope="session")
def wait_seconds(pytestconfig):
    return seconds_option(pytestconfig, "--test-wait-seconds")


@pytest.fixture
def process_deadline_seconds(pytestconfig):
    return seconds_option(pytestconfig, "--test-process-deadline-seconds")

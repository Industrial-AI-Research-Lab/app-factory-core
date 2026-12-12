"""Cleanup diagnostics carry an exception identifier, never arbitrary private text."""

import logging

import pytest


@pytest.mark.parametrize("invalid", ["multiline", "list", "number"])
@pytest.mark.parametrize("field", ["cleanup_error_type", "body_cleanup_error_type"])
def test_invalid_cleanup_details_are_redacted(
    supervisor, private_detail, caplog, invalid, field
):
    values = {
        "multiline": "OSError\n" + private_detail,
        "list": [private_detail],
        "number": 123,
    }

    with caplog.at_level(logging.WARNING):
        supervisor.log_cleanup({field: values[invalid]})

    assert "error_type=unknown" in caplog.text
    assert private_detail not in caplog.text


def test_safe_exception_identifier_remains_available_for_diagnosis(supervisor, caplog):
    with caplog.at_level(logging.WARNING):
        supervisor.log_cleanup({"cleanup_error_type": "OSError"})

    assert "error_type=OSError" in caplog.text


@pytest.mark.parametrize(
    "stderr,expected",
    [
        (b"NoCredentialsError", "NoCredentialsError"),
        (b"ClientError:AccessDenied\n", "ClientError:AccessDenied"),
        (b"ClientError:some-secret-token", "ClientError"),
        (b"SecretClass:AccessDenied", "unknown"),
        (b"has spaces and ; symbols", "unknown"),
        (b"", "unknown"),
    ],
)
def test_the_parent_logs_only_allow_listed_classes_and_codes(supervisor, stderr, expected):
    assert supervisor.diagnostic_kind(stderr) == expected

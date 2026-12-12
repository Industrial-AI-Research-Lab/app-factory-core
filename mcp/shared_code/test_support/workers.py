
import importlib
import io
import json
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def private_detail():
    return "https://private.invalid/?token=synthetic-secret"


@pytest.fixture
def completed_result():
    return SimpleNamespace(model_dump=lambda **kwargs: {"value": "completed"})


@pytest.fixture
def invoke_worker(monkeypatch, capsys):
    monkeypatch.setattr(sys, "path", sys.path.copy())

    def invoke(worker, request):
        monkeypatch.setattr(
            sys, "stdin", io.TextIOWrapper(io.BytesIO(json.dumps(request).encode()))
        )
        worker.main()
        output = capsys.readouterr()
        return SimpleNamespace(
            body=json.loads(output.out), output=output.out + output.err
        )

    return invoke


class S3CleanupContract:
    @pytest.mark.parametrize(
        "operation_failed", [False, True], ids=["success", "failure"]
    )
    def test_close_failure_preserves_the_operation_result(
        self,
        publication_request,
        invoke_worker,
        private_detail,
        monkeypatch,
        operation_failed,
    ):
        import boto3

        worker = importlib.import_module(self.worker_module)
        client = Mock()
        client.put_object.side_effect = (
            RuntimeError(private_detail) if operation_failed else None
        )
        client.close.side_effect = OSError(private_detail)
        monkeypatch.setattr(boto3, "client", lambda *args, **kwargs: client)

        reply = invoke_worker(worker, publication_request)

        assert reply.body["ok"] is (not operation_failed)
        assert reply.body["cleanup_error_type"] == "OSError"
        assert private_detail not in reply.output

"""Observe real SDK requests and stop them before any network connection."""

import base64
import importlib
import time
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest


class StopBeforeNetwork(Exception):
    """An observed request must never reach the synthetic endpoint."""


@pytest.fixture
def s3_requests(monkeypatch):
    import boto3

    endpoint = "https://objects.test.invalid"
    requests, clients = [], []
    original_client = boto3.client

    def capture(request, **kwargs):
        requests.append(request)
        raise StopBeforeNetwork

    def client(*args, **kwargs):
        options = {
            "endpoint_url": endpoint,
            "aws_access_key_id": "synthetic-access",
            "aws_secret_access_key": "synthetic-secret",
            "region_name": "us-east-1",
        }
        instance = original_client(*args, **(options | kwargs))
        instance.meta.events.register("before-send.s3", capture)
        clients.append(instance)
        return instance

    monkeypatch.setattr(boto3, "client", client)
    try:
        yield SimpleNamespace(requests=requests, endpoint=endpoint)
    finally:
        for instance in clients:
            instance.close()


@pytest.fixture
def publication_request(wait_seconds):
    return {
        "operation": "put_object",
        "arguments": {
            "Bucket": "test-results",
            "Key": "result.json",
            "Body": base64.b64encode(b"{}").decode(),
        },
        "options": {},
        "deadline": time.monotonic() + wait_seconds,
    }


class S3PublicationContract:
    def test_publication_keeps_the_bucket_in_the_request_path(
        self, s3_requests, publication_request, invoke_worker
    ):
        worker = importlib.import_module(self.worker_module)

        invoke_worker(worker, publication_request)

        (sent,) = s3_requests.requests
        bucket, key = (
            publication_request["arguments"]["Bucket"],
            publication_request["arguments"]["Key"],
        )
        assert urlsplit(sent.url).netloc == urlsplit(s3_requests.endpoint).netloc
        assert urlsplit(sent.url).path == f"/{bucket}/{key}"

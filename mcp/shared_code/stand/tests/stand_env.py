"""Stand environment for the tests: where services and dependencies are, their settings, and the fault proxies.

Addresses come from `targets.toml` (see targets.py). Helpers that run services live in stand_run.py; `stand.py` re-exports
both, so `import stand` keeps working for every test.
"""

import contextlib
import os
import ssl
import sys
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import boto3

from faults import FaultProxy

MCP_DIR = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(MCP_DIR / "shared_code" / "stand"))

import targets  # noqa: E402

T = targets.load()
CA = T.s3.ca_bundle  # trusts the stand's self-signed certificate (S3 and the HTTPS CSV source)
S3_URL, S3_KEY, S3_SECRET = T.s3.endpoint, T.s3.access_key, T.s3.secret_key
BUCKETS = {"artifacts": T.s3.bucket_artifacts, "inputs": T.s3.bucket_inputs, "results": T.s3.bucket_results}
SECRETS = (S3_SECRET, T.jev.api_key)  # never in a reply or a log
NETWORK = os.environ["STAND_NETWORK"]
PROXY_HOST = os.environ["STAND_PROXY_HOST"]  # test client's address on the stand network; fault proxies listen there
CA_IN_CONTAINER = "/certs/ca.crt"
CATALOG_IN_CONTAINER = "/stand-files/catalog.json"  # tables.CATALOG, copied into every service container
IMAGES = {
    "semantic": os.environ["STAND_IMAGE_SEMANTIC"],
    "planning": os.environ["STAND_IMAGE_PLANNING"],
    "works-csv": os.environ["STAND_IMAGE_WORKS_CSV"],
}


def s3_client(key: str = S3_KEY, secret: str = S3_SECRET):
    """A client for the test process itself (it prepares and reads objects); always the host's view of the CA."""
    return boto3.client(
        "s3",
        endpoint_url=S3_URL,
        aws_access_key_id=key,
        aws_secret_access_key=secret,
        region_name=T.s3.region,
        verify=CA,
    )


def ca_path() -> str:
    """Where the service under test finds the stand CA: a file copied into its container."""
    return CA_IN_CONTAINER


def aws_env(endpoint: str = S3_URL, key: str = S3_KEY, secret: str = S3_SECRET) -> dict:
    return {
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_ACCESS_KEY_ID": key,
        "AWS_SECRET_ACCESS_KEY": secret,
        "AWS_DEFAULT_REGION": T.s3.region,
        "AWS_CA_BUNDLE": ca_path(),
        "SSL_CERT_FILE": ca_path(),
    }


def fault_proxy(dependency: str) -> FaultProxy:
    """A fault proxy in front of a dependency, reachable by the service under test at `PROXY_HOST`."""
    return FaultProxy(*T[dependency].host_port, bind=PROXY_HOST)


def via(proxy: FaultProxy, url: str) -> str:
    """`url` with its host and port replaced by the proxy's address."""
    parts = urlsplit(url)
    return urlunsplit(parts._replace(netloc=f"{PROXY_HOST}:{proxy.port}"))


def unused_address(url: str) -> str:
    """`url` with a port nobody listens on, at the dependency's own host: a dependency that is down."""
    parts = urlsplit(url)
    return urlunsplit(parts._replace(netloc=f"{parts.hostname}:1"))


def s3url(logical_bucket: str, key: str) -> str:
    """`s3://` URL of an object; `logical_bucket` is "artifacts", "inputs" or "results" (names live in targets.toml)."""
    return f"s3://{BUCKETS[logical_bucket]}/{key}"


@contextlib.contextmanager
def broken(dependency: str, how: str):
    """Environment overrides that make one of Semantic's dependencies ("jev", "s3") misbehave in one way:
    "down", "hangs" or "drops"."""
    address = {"jev": T.jev.base_url, "s3": S3_URL}[dependency]
    with contextlib.nullcontext() if how == "down" else fault_proxy(dependency) as active:
        if active is not None:
            active.set_mode({"hangs": "blackhole", "drops": "close"}[how])
        url = unused_address(address) if active is None else via(active, address)
        yield {"TYPESAFE_BASE_URL": url} if dependency == "jev" else aws_env(endpoint=url)


def csv_host() -> str:
    """The host name (here: the address) of the HTTPS CSV source, as it goes on a host allow-list."""
    return urlsplit(T.csv_https.base_url).hostname


def csv_url(path: str) -> str:
    return f"{T.csv_https.base_url}{path}"


def put_csv(name: str, body: bytes) -> str:
    """Store `body` on the HTTPS CSV source (stand-in only) and return its URL."""
    request = urllib.request.Request(csv_url(f"/files/{name}"), data=body, method="PUT")
    urllib.request.urlopen(request, context=ssl.create_default_context(cafile=CA), timeout=10).read()
    return csv_url(f"/files/{name}")


def semantic_env(**overrides) -> dict:
    """Healthy Semantic configuration; pass overrides to break exactly one thing."""
    env = {
        "SEMANTIC_NORMATIVE_CATALOG": CATALOG_IN_CONTAINER,
        "SEMANTIC_ARTIFACT_BUCKET": BUCKETS["artifacts"],
        "TYPESAFE_API_KEY": T.jev.api_key,
        "TYPESAFE_BASE_URL": T.jev.base_url,
        **aws_env(),
    }
    return {**env, **overrides}


def semantic_chat_env(**overrides) -> dict:
    return semantic_env(
        SEMANTIC_CHOICE_API="chat",
        CHAT_API_KEY=T.jev.api_key,
        CHAT_BASE_URL=f"{T.jev.base_url}/v1",
        CHAT_MODEL="stand-chat",
        TYPESAFE_API_KEY="",
        **overrides,
    )


def planning_env(**overrides) -> dict:
    env = {
        "PLANNING_NORMATIVE_CATALOG": CATALOG_IN_CONTAINER,
        "PLANNING_CSV_ALLOWED_S3_BUCKETS": f"{BUCKETS['artifacts']},{BUCKETS['inputs']}",
        "PLANNING_RESULT_BUCKET": BUCKETS["results"],
        "PLANNING_RESULT_PREFIX": "planning-results",
        **aws_env(),
    }
    return {**env, **overrides}


def works_csv_env(**overrides) -> dict:
    # The result bucket must be on the allow-list too: the list covers reading and writing.
    env = {
        "WORKS_CSV_ALLOWED_S3_BUCKETS": f"{BUCKETS['inputs']},{BUCKETS['results']}",
        "WORKS_CSV_MAX_CONCURRENT": os.environ.get("WORKS_CSV_MAX_CONCURRENT", "2"),
        "S3_RESULT_BUCKET": BUCKETS["results"],
        "S3_RESULT_PREFIX": "works-csv",
        **aws_env(),
    }
    return {**env, **overrides}

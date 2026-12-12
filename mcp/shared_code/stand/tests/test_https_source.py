"""A CSV fetched over HTTPS: the second way (besides S3) Planning and works-csv take a table.

The source is a stand-in HTTPS server with real TLS (`fake_csv_host.py`), so the certificate check, host allow-list,
address check, redirects, size limit and timeouts run for real. Proves a table at an HTTPS address is read and each
refusal has its stable code; not a real web server's quirks (compression, chunking, slow links).

The stand's addresses look public on purpose (see targets.toml): both services refuse private addresses, so a stand on
127.0.0.1 could never show the successful path.
"""

import time

import pytest

import stand
from limits import planning as limits
from tables import GOOD

CALL = {"algorithm": "topological", "optimization_objective": "min_time"}
PLANNING_FETCH_TIMEOUT = limits.PLANNING_FETCH_TIMEOUT_SECONDS
MAX_DOWNLOAD_BYTES = limits.PLANNING_MAX_DOWNLOAD_BYTES
HOST = stand.csv_host()


@pytest.fixture(scope="module", autouse=True)
def table_on_the_source():
    stand.put_csv("good.csv", GOOD)
    stand.put_csv("empty.csv", b"")
    stand.put_csv("too-big.csv", GOOD + b"#" * MAX_DOWNLOAD_BYTES)


def planning_env(hosts=HOST, **overrides):
    return stand.planning_env(PLANNING_CSV_ALLOWED_HOSTS=hosts, **overrides)


@pytest.fixture(scope="module")
def planning(log_dir):
    with stand.running("planning", planning_env(), log_dir, name="https-healthy") as service:
        yield service


def schedule(url, csv_url, timeout=120):
    return stand.call(url, "schedule_project", {"csv_url": csv_url, **CALL}, timeout=timeout)


def refused(reply, code):
    assert reply.is_error and reply.code == code, f"expected {code}, got {reply.code}: {reply.text[:200]}"


@pytest.mark.parametrize("path", ["/files/good.csv", "/redirect/good.csv"], ids=["direct", "same-host-redirect"])
def test_planning_schedules_a_table_served_over_https(planning, path):
    reply = schedule(planning.url, stand.csv_url(path))
    assert not reply.is_error, reply.text
    assert {work["id"] for work in reply.structured["works"]} == {"W1", "W2"}


def test_an_endless_body_without_a_length_is_cut_off_at_the_size_limit(planning):
    started = time.monotonic()
    refused(schedule(planning.url, stand.csv_url("/endless")), "E_DOWNLOAD_FAILED")
    assert time.monotonic() - started < PLANNING_FETCH_TIMEOUT + 15


def test_a_source_that_hangs_is_given_up_on_within_the_fetch_timeout(planning):
    started = time.monotonic()
    refused(schedule(planning.url, stand.csv_url("/hang")), "E_DOWNLOAD_FAILED")
    assert time.monotonic() - started < PLANNING_FETCH_TIMEOUT + 15


def test_a_certificate_the_service_does_not_trust_is_a_download_failure(log_dir):
    env = planning_env()
    del env["SSL_CERT_FILE"]  # the stand certificate is self-signed: without the CA it must not be accepted
    with stand.running("planning", env, log_dir, name="https-untrusted") as service:
        refused(schedule(service.url, stand.csv_url("/files/good.csv")), "E_DOWNLOAD_FAILED")


def test_a_source_that_is_down_is_a_download_failure(log_dir):
    base = stand.unused_address(stand.csv_url("/files/good.csv"))
    with stand.running("planning", planning_env(), log_dir, name="https-down") as service:
        refused(schedule(service.url, base), "E_DOWNLOAD_FAILED")


@pytest.mark.parametrize("mode", ["blackhole", "close"])
def test_a_source_behind_a_faulty_link_is_a_download_failure_in_bounded_time(log_dir, mode):
    with stand.fault_proxy("csv_https") as proxy:
        proxy.set_mode(mode)
        with stand.running("planning", planning_env(hosts=stand.PROXY_HOST), log_dir, name=f"https-{mode}") as service:
            started = time.monotonic()
            refused(schedule(service.url, stand.via(proxy, stand.csv_url("/files/good.csv"))), "E_DOWNLOAD_FAILED")
    assert time.monotonic() - started < PLANNING_FETCH_TIMEOUT + 15


def works_csv_env(**overrides):
    return stand.works_csv_env(WORKS_CSV_ALLOWED_HOSTS=HOST, **overrides)


@pytest.fixture(scope="module")
def works_csv(log_dir):
    with stand.running("works-csv", works_csv_env(), log_dir, name="https-healthy") as service:
        yield service


def normalize(url, csv_url, timeout=120):
    return stand.call(url, "works_csv_download_normalize_upload", {"csv_url": csv_url}, timeout=timeout)


def test_works_csv_normalizes_a_table_served_over_https_and_returns_a_link(works_csv):
    reply = normalize(works_csv.url, stand.csv_url("/files/good.csv"))
    assert not reply.is_error, reply.text
    body = reply.structured
    assert body["rows_count"] == 2 and body["delimiter"] == ";"
    assert body["csv_url"].startswith("https://"), "a link to the stored result is always https"

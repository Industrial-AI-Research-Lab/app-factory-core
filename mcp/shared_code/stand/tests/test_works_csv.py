"""works-csv against the real S3 protocol: read a table, normalize it, store the result, hand back a link.

works-csv is not part of the Semantic -> Planning chain, but the stand covers its one network tool. Real service
process, real S3 (RustFS, TLS); the child process that downloads from S3 is the real one.
"""

import ssl
import urllib.request

import pytest

import stand

SOURCE = "activity_id;activity_name;volume;measurement\nW1;Foundation pouring;10;m3\nW2;Roof insulation;50;m2\n"
FAILURES = (*stand.SECRETS, "wrong-secret-xyz")


@pytest.fixture(scope="module", autouse=True)
def table():
    stand.s3_client().put_object(Bucket=stand.BUCKETS["inputs"], Key="works.csv", Body=SOURCE.encode())


def normalize(env, log_dir, name):
    with stand.running("works-csv", env, log_dir, name=name) as service:
        reply = stand.call(
            service.url,
            "works_csv_download_normalize_upload",
            {"csv_url": stand.s3url("inputs", "works.csv")},
            timeout=120,
        )
        return reply, service.log()


def test_a_table_is_normalized_stored_and_the_returned_link_serves_the_stored_file(log_dir):
    reply, log = normalize(stand.works_csv_env(), log_dir, "healthy")
    assert not reply.is_error, reply.text
    body = reply.structured
    assert body["rows_count"] == 2 and body["delimiter"] == ";"
    link = body["csv_url"]
    assert link.startswith(stand.S3_URL + "/" + stand.BUCKETS["results"] + "/works-csv/")
    served = (
        urllib.request.urlopen(link, context=ssl.create_default_context(cafile=stand.CA), timeout=10).read().decode()
    )
    assert served.splitlines()[0] == ";".join(body["columns"]) and served.count("\n") == 3
    assert [
        secret for secret in FAILURES if secret in link + log
    ] == [], "the link carries a signature, never the secret"


@pytest.mark.parametrize(
    "name,env,code",
    [
        ("s3-down", stand.aws_env(endpoint=stand.unused_address(stand.S3_URL)), "E_DOWNLOAD_FAILED"),
        ("wrong-secret", stand.aws_env(secret="wrong-secret-xyz"), "E_DOWNLOAD_FAILED"),
    ],
    ids=["s3-down", "wrong-secret"],
)
def test_a_storage_that_is_down_or_refuses_is_a_download_failure_without_the_secret(log_dir, name, env, code):
    reply, log = normalize(stand.works_csv_env(**env), log_dir, name)
    assert reply.is_error and reply.code == code, reply.text[:200]
    assert [secret for secret in FAILURES if secret in reply.text + log] == []


def test_a_result_bucket_that_does_not_exist_is_an_upload_failure_after_a_successful_download(log_dir):
    env = stand.works_csv_env(
        S3_RESULT_BUCKET="no-such-bucket", WORKS_CSV_ALLOWED_S3_BUCKETS=f"{stand.BUCKETS['inputs']},no-such-bucket"
    )
    reply, _ = normalize(env, log_dir, "no-result-bucket")
    assert reply.is_error and reply.code == "E_UPLOAD_FAILED", reply.text[:200]

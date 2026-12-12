"""One slow dependency must delay only its own call, never the whole service.

Each service starts with one dependency that accepts connections and then hangs. A second client's tool-list request
made meanwhile must still be answered at once, not wait for the hang.
"""

import threading
import time

import stand

ANSWER_BUDGET_SECONDS = 3


def while_hung(service, env, tool, arguments, log_dir):
    """Start `tool` against a hanging dependency, then time `list_tools` on the same service."""
    with stand.running(service, env, log_dir, name="responsive") as running:
        worker = threading.Thread(target=lambda: stand.call(running.url, tool, arguments, timeout=100))
        worker.start()
        time.sleep(5)
        started = time.monotonic()
        stand.list_tools(running.url)
        answered_in = time.monotonic() - started
        worker.join(100)
    return answered_in


def test_works_csv_stays_responsive_while_the_object_store_hangs(log_dir):
    with stand.fault_proxy("s3") as proxy:
        proxy.set_mode("blackhole")
        env = stand.works_csv_env(**stand.aws_env(endpoint=stand.via(proxy, stand.S3_URL)))
        answered_in = while_hung(
            "works-csv",
            env,
            "works_csv_download_normalize_upload",
            {"csv_url": stand.s3url("inputs", "good.csv")},
            log_dir,
        )
    assert answered_in < ANSWER_BUDGET_SECONDS


def test_semantic_stays_responsive_while_jev_hangs(log_dir):
    from conftest import project_graph

    with stand.broken("jev", "hangs") as env:
        answered_in = while_hung("semantic", stand.semantic_env(**env), "map_project_graph", {"project": project_graph()}, log_dir)
    assert answered_in < ANSWER_BUDGET_SECONDS

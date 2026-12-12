
import json
import time
from concurrent.futures import ThreadPoolExecutor

from .versions import (
    ALLOWED,
    APPS,
    BACKEND_NAMESPACE,
    MCP_NAMESPACE,
    OUTSIDER_NAMESPACE,
    PLACEHOLDERS,
    PORTS,
)


def case(source, namespace, target, host, port, allowed, protocol="tcp"):
    return {
        "id": f"{source}/{target}/{protocol}/{port}",
        "source": source,
        "namespace": namespace,
        "target": target,
        "host": host,
        "port": port,
        "protocol": protocol,
        "allowed": allowed,
    }


def matrix(addresses):
    cases = []
    for app in APPS:
        for target in [*PLACEHOLDERS.values(), "unlisted"]:
            for port in PORTS:
                cases.append(
                    case(
                        app,
                        MCP_NAMESPACE,
                        target,
                        addresses[target],
                        port,
                        (target, port) in ALLOWED[app],
                    )
                )
        for target in ("dns", "dns-wrong-namespace", "dns-wrong-label"):
            for protocol in ("dns-udp", "dns-tcp"):
                cases.append(
                    case(
                        app,
                        MCP_NAMESPACE,
                        target,
                        addresses[target],
                        53,
                        target == "dns",
                        protocol,
                    )
                )
    for source, namespace in [
        ("backend", BACKEND_NAMESPACE),
        ("outsider", OUTSIDER_NAMESPACE),
        ("same-namespace", MCP_NAMESPACE),
    ]:
        for app in APPS:
            for port in (8080, 8081):
                cases.append(
                    case(
                        source,
                        namespace,
                        app,
                        addresses[app],
                        port,
                        source == "backend" and port == 8080,
                    )
                )
    # Unrestricted observer proves dependency listeners stay healthy during denials.
    for target in [*PLACEHOLDERS.values(), "unlisted"]:
        for port in PORTS:
            cases.append(
                case(
                    "outsider",
                    OUTSIDER_NAMESPACE,
                    target,
                    addresses[target],
                    port,
                    True,
                )
            )
    for target in ("dns", "dns-wrong-namespace", "dns-wrong-label"):
        for protocol in ("dns-udp", "dns-tcp"):
            cases.append(
                case(
                    "outsider",
                    OUTSIDER_NAMESPACE,
                    target,
                    addresses[target],
                    53,
                    True,
                    protocol,
                )
            )
    return cases


def expectations(cases, phase):
    if phase not in {"baseline", "enforced", "dns-removed", "dns-restored", "removed"}:
        raise ValueError(f"unknown phase: {phase}")
    result = []
    for original in cases:
        item = dict(original)
        allowed = (
            item["allowed"]
            if phase in ("enforced", "dns-removed", "dns-restored")
            else True
        )
        if (
            phase == "dns-removed"
            and item["source"] in APPS
            and item["target"] == "dns"
        ):
            allowed = False
        item["expected"] = "reachable" if allowed else "blocked"
        result.append(item)
    return result


def batch(cluster, source_cases):
    first = source_cases[0]
    result = cluster.kubectl(
        "exec",
        "-i",
        "-n",
        first["namespace"],
        first["source"],
        "--",
        "python",
        "/fixture/probe.py",
        "check",
        stdin=json.dumps(source_cases),
        timeout=90,
    )
    observed = json.loads(result.stdout)
    if {item["id"] for item in observed} != {
        item["id"] for item in source_cases
    } or len(observed) != len(source_cases):
        raise RuntimeError("probe did not return exactly the requested cases")
    return {item["id"]: item for item in observed}


def run_phase(cluster, cases, phase, report):
    expected = expectations(cases, phase)
    groups = {}
    for item in expected:
        groups.setdefault((item["namespace"], item["source"]), []).append(item)
    deadline = time.monotonic() + 60
    stable = 0
    attempts = 0
    while True:
        attempts += 1
        with ThreadPoolExecutor(max_workers=6) as executor:
            batches = list(
                executor.map(lambda group: batch(cluster, group), groups.values())
            )
        observations = {
            key: value
            for batch_result in batches
            for key, value in batch_result.items()
        }
        results = [
            {
                **item,
                "actual": observations[item["id"]]["status"],
                "detail": observations[item["id"]].get("detail", ""),
            }
            for item in expected
        ]
        failures = [item for item in results if item["actual"] != item["expected"]]
        stable = 0 if failures else stable + 1
        report["attempts"].append(
            {"phase": phase, "attempt": attempts, "failures": failures}
        )
        if stable >= 2 or time.monotonic() >= deadline:
            report["phases"].append(
                {"name": phase, "attempts": attempts, "cases": results}
            )
            print(
                f"[NETPOL] phase={phase} cases={len(results)} failures={len(failures)}",
                flush=True,
            )
            if failures or stable < 2:
                raise AssertionError(
                    f"{phase}: permission matrix did not converge; see results.json"
                )
            return
        # Policies are asynchronous; require two complete matching rounds, not
        # one transient timeout, and retain every failed attempt in the report.
        time.sleep(1)

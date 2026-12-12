"""The local stand must test the shipped permissions, not manufacture its oracle."""

import copy
import json
from pathlib import Path

import pytest
import yaml
from network_policy_stand.checks import batch, expectations, matrix, run_phase
from network_policy_stand.policy import render, without_dns
from network_policy_stand.probe import check
from network_policy_stand.versions import (
    APPS,
    BACKEND_NAMESPACE,
    MCP_NAMESPACE,
    PLACEHOLDERS,
)


@pytest.fixture
def addresses():
    names = [
        *PLACEHOLDERS.values(),
        "unlisted",
        *APPS,
        "dns",
        "dns-wrong-label",
        "dns-wrong-namespace",
    ]
    return {name: f"10.244.0.{index}" for index, name in enumerate(names, start=10)}


@pytest.fixture
def source():
    repo_root = Path(__file__).resolve().parents[4]
    return (repo_root / "infra/k8s/mcp/network-policy.yaml").read_text()


def test_render_changes_only_test_namespace_backend_and_dependency_addresses(
    source, addresses
):
    original = list(yaml.safe_load_all(source))
    actual = render(source, addresses)
    restored = copy.deepcopy(actual)
    reverse = {f"{addresses[name]}/32": cidr for cidr, name in PLACEHOLDERS.items()}
    for document in restored:
        assert document["metadata"].pop("namespace") == MCP_NAMESPACE
        for rule in document["spec"].get("ingress", []):
            for peer in rule.get("from", []):
                labels = peer.get("namespaceSelector", {}).get("matchLabels", {})
                if labels.get("kubernetes.io/metadata.name") == BACKEND_NAMESPACE:
                    labels["kubernetes.io/metadata.name"] = "AppFactory-backend"
        for rule in document["spec"].get("egress", []):
            for peer in rule.get("to", []):
                if "ipBlock" in peer:
                    peer["ipBlock"]["cidr"] = reverse[peer["ipBlock"]["cidr"]]
    assert restored == original
    assert len(actual) == 5


def test_render_refuses_unmapped_destinations_instead_of_contacting_them(
    source, addresses
):
    with pytest.raises(ValueError, match="unmapped source CIDR"):
        render(source.replace("192.0.2.40/32", "203.0.113.40/32"), addresses)


def test_render_rejects_incomplete_or_invalid_fixture_addresses(source, addresses):
    addresses["csv"] = "not-an-address"
    with pytest.raises(ValueError):
        render(source, addresses)
    with pytest.raises(ValueError, match="expected dependency placeholders"):
        render(yaml.safe_dump(next(iter(yaml.safe_load_all(source)))), addresses)


def test_matrix_has_independent_cross_service_wrong_port_and_dns_denials(addresses):
    cases = matrix(addresses)
    assert len(cases) == len({item["id"] for item in cases}) == 122
    by_id = {item["id"]: item for item in expectations(cases, "enforced")}
    allowed = {
        item["id"] for item in cases if item["allowed"] and item["source"] in APPS
    }
    # Six dependency connections plus UDP/TCP DNS for three apps.
    assert len(allowed) == 12
    assert by_id["oil-gas-planning/s3/tcp/443"]["expected"] == "reachable"
    assert by_id["oil-gas-planning/s3/tcp/5432"]["expected"] == "blocked"
    assert by_id["oil-gas-semantic/choice/tcp/443"]["expected"] == "reachable"
    assert by_id["oil-gas-planning/choice/tcp/443"]["expected"] == "blocked"
    assert by_id["oil-gas-works-csv/choice/tcp/443"]["expected"] == "blocked"
    assert by_id["oil-gas-semantic/csv/tcp/443"]["expected"] == "blocked"
    assert by_id["oil-gas-semantic/dns-wrong-label/dns-udp/53"]["expected"] == "blocked"
    assert (
        by_id["oil-gas-semantic/dns-wrong-namespace/dns-tcp/53"]["expected"]
        == "blocked"
    )
    assert by_id["backend/oil-gas-planning/tcp/8080"]["expected"] == "reachable"
    assert by_id["backend/oil-gas-planning/tcp/8081"]["expected"] == "blocked"
    assert by_id["same-namespace/oil-gas-planning/tcp/8080"]["expected"] == "blocked"


@pytest.mark.parametrize("phase", ["baseline", "removed"])
def test_baseline_and_removal_require_every_connection_to_work(addresses, phase):
    assert {item["expected"] for item in expectations(matrix(addresses), phase)} == {
        "reachable"
    }


def test_dns_negative_control_and_restoration_do_not_relax_other_rules(
    source, addresses
):
    policies = render(source, addresses)
    assert len(without_dns(policies)) == 4
    assert len(policies) == 5
    cases = matrix(addresses)
    enforced = expectations(cases, "enforced")
    removed = expectations(cases, "dns-removed")
    changed = [
        item
        for before, item in zip(enforced, removed)
        if before["expected"] != item["expected"]
    ]
    assert len(changed) == 6
    assert all(
        item["target"] == "dns" and item["expected"] == "blocked" for item in changed
    )
    assert enforced == expectations(cases, "dns-restored")


def test_connection_refused_is_an_error_not_evidence_of_policy_blocking():
    # A local closed socket is deterministic; do not depend on Internet routing.
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        result = check(
            {"id": "closed", "protocol": "tcp", "host": "127.0.0.1", "port": port}
        )
    assert result["status"] == "error"


def test_probe_transport_failure_is_not_a_successful_network_denial(addresses):
    class BrokenExec:
        def kubectl(self, *args, **kwargs):
            raise RuntimeError("exec unavailable")

    with pytest.raises(RuntimeError, match="exec unavailable"):
        batch(BrokenExec(), [matrix(addresses)[0]])


def test_missing_probe_responses_fail_instead_of_silently_dropping_cases(addresses):
    class EmptyExec:
        def kubectl(self, *args, **kwargs):
            from types import SimpleNamespace

            return SimpleNamespace(stdout=json.dumps([]))

    with pytest.raises(RuntimeError, match="exactly the requested cases"):
        batch(EmptyExec(), [matrix(addresses)[0]])


def test_unknown_phase_cannot_silently_relax_the_oracle(addresses):
    with pytest.raises(ValueError, match="unknown phase"):
        expectations(matrix(addresses), "typo")


def test_an_inactive_filter_fails_the_enforced_phase(monkeypatch, addresses):
    from network_policy_stand import checks

    class AlwaysReachable:
        def kubectl(self, *args, stdin=None, **kwargs):
            from types import SimpleNamespace

            return SimpleNamespace(
                stdout=json.dumps(
                    [
                        {"id": item["id"], "status": "reachable"}
                        for item in json.loads(stdin)
                    ]
                )
            )

    clock = iter([0, 61])
    monkeypatch.setattr(checks.time, "monotonic", lambda: next(clock))
    report = {"attempts": [], "phases": []}
    with pytest.raises(AssertionError, match="did not converge"):
        run_phase(AlwaysReachable(), matrix(addresses), "enforced", report)
    assert report["attempts"][0]["failures"]

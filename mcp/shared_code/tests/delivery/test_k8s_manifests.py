"""Kubernetes manifests and compose files agree with each other and with the tool contract."""

import pytest
import yaml


@pytest.fixture
def documents(repo_root):
    def read(name: str) -> list:
        text = (repo_root / "infra" / "k8s" / "mcp" / name).read_text(encoding="utf-8")
        return [document for document in yaml.safe_load_all(text) if document]

    return read


@pytest.fixture
def deployment(documents):
    def read(name: str) -> dict:
        return next(document for document in documents(name) if document.get("kind") == "Deployment")

    return read


@pytest.mark.parametrize(
    "name",
    ["planning-deployment.yaml", "semantic-deployment.yaml", "works-csv-deployment.yaml"],
)
def test_each_deployment_runs_the_one_shared_probe_with_its_tools(
    repo_root, deployment, contract_tools, name
):
    pod = deployment(name)["spec"]["template"]["spec"]
    container = pod["containers"][0]
    command = container["readinessProbe"]["exec"]["command"]

    assert command[:2] == ["python3", "/probe/readiness_probe.py"]
    assert sorted(command[2:]) == sorted(contract_tools[name]), "exactly the contract tools, none twice"
    assert {"name": "readiness-probe", "mountPath": "/probe", "readOnly": True} in container["volumeMounts"]
    assert {"name": "readiness-probe", "configMap": {"name": "mcp-readiness-probe", "defaultMode": 0o555}} in pod[
        "volumes"
    ]
    manifest = (repo_root / "infra" / "k8s" / "mcp" / name).read_text(encoding="utf-8")
    assert "urllib" not in manifest, "no inline copy of the probe"
    assert pod["terminationGracePeriodSeconds"] >= 320


def test_the_kustomization_generates_the_probe_configmap_from_that_script(documents):
    kustomization = documents("kustomization.yaml")[0]
    generator = next(
        item for item in kustomization["configMapGenerator"] if item["name"] == "mcp-readiness-probe"
    )

    assert generator["files"] == ["readiness_probe.py"]
    assert kustomization["generatorOptions"]["disableNameSuffixHash"] is True
    assert "network-policy.yaml" in kustomization["resources"]
    assert "commonLabels" not in kustomization


def test_planning_limits_may_be_missing_from_the_configmap_because_the_code_has_defaults(deployment):
    container = deployment("planning-deployment.yaml")["spec"]["template"]["spec"]["containers"][0]
    env = {item["name"]: item for item in container["env"]}

    for name in ("PLANNING_MAX_CONCURRENT", "PLANNING_DEADLINE_SECONDS", "PLANNING_ADMISSION_TIMEOUT_SECONDS"):
        assert env[name]["valueFrom"]["configMapKeyRef"]["optional"] is True
    assert env["OMP_NUM_THREADS"]["value"] == "1"
    required = env["MCP_ALLOWED_HOSTS"]["valueFrom"]["configMapKeyRef"]
    assert required.get("optional") is not True, "required settings stay required"


def test_compose_passes_the_limits_the_readme_documents(repo_root):
    compose = (repo_root / "mcp" / "planning" / "compose.yaml").read_text(encoding="utf-8")

    assert "PLANNING_MAX_CONCURRENT:" in compose
    assert "PLANNING_DEADLINE_SECONDS:" in compose
    assert "PLANNING_ADMISSION_TIMEOUT_SECONDS:" in compose


@pytest.mark.parametrize(
    "name,variable",
    [("planning-deployment.yaml", "PLANNING_NORMATIVE_CATALOG"), ("semantic-deployment.yaml", "SEMANTIC_NORMATIVE_CATALOG")],
)
def test_both_services_require_the_one_normative_catalog(deployment, name, variable):
    pod = deployment(name)["spec"]["template"]["spec"]
    container = pod["containers"][0]
    env = {item["name"]: item for item in container["env"]}

    assert env[variable]["valueFrom"]["configMapKeyRef"].get("optional") is not True
    assert {"name": "normative-catalog", "mountPath": "/etc/normative-catalog", "readOnly": True} in container["volumeMounts"]
    assert {"name": "normative-catalog", "secret": {"secretName": "oil-gas-normative-catalog"}} in pod["volumes"]


@pytest.mark.parametrize("key", ["TYPESAFE_API_KEY", "CHAT_API_KEY"])
def test_semantic_takes_each_choice_key_from_its_secret(deployment, key):
    container = deployment("semantic-deployment.yaml")["spec"]["template"]["spec"]["containers"][0]
    env = {item["name"]: item for item in container["env"]}
    assert env[key]["valueFrom"]["secretKeyRef"] == {"name": "oil-gas-semantic-secrets", "key": key, "optional": True}


def test_only_the_backend_namespace_may_reach_the_mcp_pods(documents):
    policy = documents("network-policy.yaml")[0]

    assert policy["kind"] == "NetworkPolicy"
    assert policy["spec"]["policyTypes"] == ["Ingress"]
    (rule,) = policy["spec"]["ingress"]
    assert rule["ports"] == [{"protocol": "TCP", "port": 8080}]
    assert len(rule["from"]) == 1

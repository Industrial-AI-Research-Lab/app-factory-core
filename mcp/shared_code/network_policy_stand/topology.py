"""Unprivileged fake workloads; only the trusted runner has Docker access."""

from pathlib import Path

from .versions import (
    APPS,
    BACKEND_NAMESPACE,
    DEPENDENCY_NAMESPACE,
    MCP_NAMESPACE,
    OUTSIDER_NAMESPACE,
    PLACEHOLDERS,
    PROBE_IMAGE,
)


def pod(name, namespace, labels=None):
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": name, "namespace": namespace, "labels": labels or {}},
        "spec": {
            "automountServiceAccountToken": False,
            "securityContext": {
                "runAsUser": 10001,
                "runAsGroup": 10001,
                "runAsNonRoot": True,
            },
            "containers": [
                {
                    "name": "probe",
                    "image": PROBE_IMAGE,
                    "imagePullPolicy": "Never",
                    "command": ["python", "/fixture/probe.py", "serve"],
                    "securityContext": {
                        "allowPrivilegeEscalation": False,
                        "readOnlyRootFilesystem": True,
                        "capabilities": {"drop": ["ALL"], "add": ["NET_BIND_SERVICE"]},
                    },
                    "env": [{"name": "PYTHONDONTWRITEBYTECODE", "value": "1"}],
                    "volumeMounts": [
                        {"name": "fixture", "mountPath": "/fixture", "readOnly": True}
                    ],
                    "readinessProbe": {"tcpSocket": {"port": 8080}, "periodSeconds": 1},
                    "resources": {
                        "requests": {"cpu": "10m", "memory": "16Mi"},
                        "limits": {"cpu": "250m", "memory": "96Mi"},
                    },
                }
            ],
            "volumes": [{"name": "fixture", "configMap": {"name": "netpol-fixture"}}],
        },
    }


def install(cluster):
    namespaces = [
        MCP_NAMESPACE,
        BACKEND_NAMESPACE,
        DEPENDENCY_NAMESPACE,
        OUTSIDER_NAMESPACE,
    ]
    cluster.apply(
        [
            {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": ns}}
            for ns in namespaces
        ]
    )
    namespaces.append("kube-system")
    cluster.apply(
        [
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": "netpol-fixture", "namespace": ns},
                "data": {"probe.py": Path(__file__).with_name("probe.py").read_text()},
            }
            for ns in namespaces
        ]
    )
    workloads = [pod(app, MCP_NAMESPACE, {"app": app}) for app in APPS]
    workloads += [
        pod(name, DEPENDENCY_NAMESPACE) for name in [*PLACEHOLDERS.values(), "unlisted"]
    ]
    workloads += [
        pod("backend", BACKEND_NAMESPACE),
        pod("outsider", OUTSIDER_NAMESPACE),
        pod("same-namespace", MCP_NAMESPACE),
        pod("dns-wrong-namespace", DEPENDENCY_NAMESPACE, {"k8s-app": "kube-dns"}),
        pod("dns-wrong-label", "kube-system", {"k8s-app": "not-kube-dns"}),
    ]
    cluster.apply(workloads)
    for workload in workloads:
        cluster.kubectl(
            "wait",
            "--for=condition=Ready",
            f"pod/{workload['metadata']['name']}",
            "-n",
            workload["metadata"]["namespace"],
            "--timeout=120s",
            timeout=150,
        )
    addresses = {}
    for workload in workloads:
        meta = workload["metadata"]
        state = cluster.get("pod", meta["name"], "-n", meta["namespace"])
        addresses[meta["name"]] = state["status"]["podIP"]
    dns = cluster.get("service", "kube-dns", "-n", "kube-system")
    addresses["dns"] = dns["spec"]["clusterIP"]
    return addresses

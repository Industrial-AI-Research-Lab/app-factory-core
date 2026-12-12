"""Only operate on a fresh, uniquely named cluster and its private kubeconfig."""

import json
import subprocess
from pathlib import Path

import yaml

from .versions import CALICO_IMAGES, KIND_NODE, PROBE_IMAGE

OUT = Path("/out")


def command(args, *, stdin=None, timeout=180, check=True):
    result = subprocess.run(
        args, check=False, input=stdin, text=True, capture_output=True, timeout=timeout
    )
    with (OUT / "commands.log").open("a") as stream:
        stream.write(f"$ {' '.join(args)}\n{result.stdout}{result.stderr}\n")
    if check and result.returncode:
        raise RuntimeError(
            f"command failed ({result.returncode}): {' '.join(args)}; see commands.log"
        )
    return result


class Cluster:
    def __init__(self, name):
        self.name = name
        self.kubeconfig = "/work/kubeconfig"
        self.context = f"kind-{name}"
        self.started = False

    def kubectl(self, *args, stdin=None, timeout=180, check=True):
        return command(
            [
                "kubectl",
                "--kubeconfig",
                self.kubeconfig,
                "--context",
                self.context,
                "--request-timeout=45s",
                *args,
            ],
            stdin=stdin,
            timeout=timeout,
            check=check,
        )

    def apply(self, documents):
        self.kubectl("apply", "-f", "-", stdin=yaml.safe_dump_all(documents))

    def get(self, *args):
        return json.loads(self.kubectl("get", *args, "-o", "json").stdout)

    def start(self):
        if self.name in command(["kind", "get", "clusters"]).stdout.splitlines():
            raise RuntimeError("refusing to reuse an existing cluster")
        config = {
            "kind": "Cluster",
            "apiVersion": "kind.x-k8s.io/v1alpha4",
            "networking": {"disableDefaultCNI": True, "podSubnet": "10.244.0.0/16"},
            "nodes": [{"role": "control-plane"}],
        }
        Path("/work/kind.yaml").write_text(yaml.safe_dump(config))
        print("[NETPOL] creating single-node kind cluster", flush=True)
        self.started = True  # Also clean up a partially created cluster.
        command(
            [
                "kind",
                "create",
                "cluster",
                "--name",
                self.name,
                "--image",
                KIND_NODE,
                "--config",
                "/work/kind.yaml",
                "--kubeconfig",
                self.kubeconfig,
                "--retain",
            ],
            timeout=600,
        )
        # The runner is on the same dedicated Docker network as the kind node;
        # never use a host-published API port or the operator's kubeconfig.
        command(
            [
                "kind",
                "export",
                "kubeconfig",
                "--name",
                self.name,
                "--internal",
                "--kubeconfig",
                self.kubeconfig,
            ]
        )
        platform = command(
            ["docker", "version", "--format", "{{.Server.Os}}/{{.Server.Arch}}"]
        ).stdout.strip()
        for image in [*CALICO_IMAGES, PROBE_IMAGE]:
            print(f"[NETPOL] preparing {image}", flush=True)
            cached = command(["docker", "image", "inspect", image], check=False)
            if cached.returncode:
                command(["docker", "pull", "--platform", platform, image], timeout=600)
            # Docker's containerd image store may retain a multi-platform index
            # with unloaded foreign manifests. Export only the node's platform.
            archive = "/transfer/image.tar"
            command(
                [
                    "docker",
                    "image",
                    "save",
                    "--platform",
                    platform,
                    "-o",
                    archive,
                    image,
                ],
                timeout=300,
            )
            command(
                ["kind", "load", "image-archive", "--name", self.name, archive],
                timeout=300,
            )
            Path(archive).unlink()
        calico = list(yaml.safe_load_all(Path("/opt/tools/calico.yaml").read_text()))
        for doc in calico:
            if (
                doc.get("kind") == "DaemonSet"
                and doc["metadata"]["name"] == "calico-node"
            ):
                env = doc["spec"]["template"]["spec"]["containers"][0]["env"]
                env[:] = [
                    item for item in env if item["name"] != "CALICO_IPV4POOL_CIDR"
                ]
                env.append({"name": "CALICO_IPV4POOL_CIDR", "value": "10.244.0.0/16"})
        # Large Calico CRDs exceed the client-side apply annotation limit.
        self.kubectl("create", "-f", "-", stdin=yaml.safe_dump_all(calico), timeout=180)
        self.kubectl(
            "rollout",
            "status",
            "daemonset/calico-node",
            "-n",
            "kube-system",
            "--timeout=240s",
            timeout=270,
        )
        self.kubectl(
            "wait",
            "--for=condition=Ready",
            "nodes",
            "--all",
            "--timeout=180s",
            timeout=210,
        )
        self.kubectl(
            "rollout",
            "status",
            "deployment/coredns",
            "-n",
            "kube-system",
            "--timeout=180s",
            timeout=210,
        )

    def diagnostics(self):
        if not self.started:
            return
        # A failed kubelet bootstrap may leave no API or kubeconfig at all.
        # Get the actual node journals before deleting the failed cluster.
        nodes = command(
            ["kind", "get", "nodes", "--name", self.name], check=False, timeout=20
        )
        for node in nodes.stdout.splitlines():
            for service in ("kubelet", "containerd"):
                result = command(
                    [
                        "docker",
                        "exec",
                        node,
                        "journalctl",
                        "--no-pager",
                        "-u",
                        service,
                        "-n",
                        "150",
                    ],
                    check=False,
                    timeout=20,
                )
                (OUT / f"{node}-{service}.log").write_text(
                    result.stdout + result.stderr
                )
        if not Path(self.kubeconfig).exists():
            return
        commands = {
            "pods.json": ("get", "pods", "-A", "-o", "json"),
            "policies.yaml": ("get", "networkpolicies", "-A", "-o", "yaml"),
            "events.txt": (
                "get",
                "events",
                "-A",
                "--sort-by=.metadata.creationTimestamp",
            ),
            "calico.log": (
                "logs",
                "-n",
                "kube-system",
                "-l",
                "k8s-app=calico-node",
                "--all-containers",
                "--tail=200",
            ),
        }
        for filename, args in commands.items():
            try:
                result = self.kubectl(*args, check=False, timeout=60)
                (OUT / filename).write_text(result.stdout + result.stderr)
            except (subprocess.TimeoutExpired, OSError) as exc:
                (OUT / filename).write_text(f"diagnostic failed: {type(exc).__name__}")

    def cleanup(self):
        if not self.started:
            return True
        result = command(
            [
                "kind",
                "delete",
                "cluster",
                "--name",
                self.name,
                "--kubeconfig",
                self.kubeconfig,
            ],
            check=False,
            timeout=120,
        )
        remaining = command(
            [
                "docker",
                "ps",
                "-aq",
                "--filter",
                f"label=io.x-k8s.kind.cluster={self.name}",
            ],
            check=False,
        )
        return (
            result.returncode == 0
            and remaining.returncode == 0
            and not remaining.stdout.strip()
        )

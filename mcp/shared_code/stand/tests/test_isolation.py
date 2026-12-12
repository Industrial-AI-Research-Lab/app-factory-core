"""The services run in a network with no route out: proven from inside each service's own container.

Each probe has a positive control (the inside host), so "no internet" cannot pass just because nothing is reachable.
"""

import ast
import subprocess

import pytest

import stand

PROBE = """
import socket, sys
def reaches(host, port):
    try:
        socket.create_connection((host, port), timeout=3).close()
        return True
    except OSError:
        return False
def resolves(name):
    try:
        socket.gethostbyname(name)
        return True
    except OSError:
        return False
inside_host, inside_port = sys.argv[1], int(sys.argv[2])
print({"inside": reaches(inside_host, inside_port), "internet_ip": reaches("1.1.1.1", 443),
       "internet_ip_2": reaches("8.8.8.8", 53), "dns": resolves("example.com")})
"""

ENVS = {"semantic": stand.semantic_env, "planning": stand.planning_env, "works-csv": stand.works_csv_env}


@pytest.mark.parametrize("service", list(ENVS))
def test_a_service_container_reaches_its_dependencies_and_nothing_else(log_dir, service):
    s3_host, s3_port = stand.T.s3.host_port
    with stand.running(service, ENVS[service](), log_dir, name="isolation") as running:
        out = subprocess.run(
            ["docker", "exec", running.container, "python", "-c", PROBE, s3_host, str(s3_port)],
            capture_output=True,
            text=True,
            timeout=60,
        )
    assert out.returncode == 0, out.stderr[-300:]
    assert ast.literal_eval(out.stdout) == {"inside": True, "internet_ip": False, "internet_ip_2": False, "dns": False}

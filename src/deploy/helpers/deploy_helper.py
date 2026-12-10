"""Deploy helper utilities.

Internal helpers for building and pushing trivial web app images with the
backend's Docker, to be used by deploy prototypes and the deploy agent
(GenericAgent).

This module is intentionally small and focused on a minimal "hello world"
static app flow. Higher-level deploy orchestration (creating DeploymentSummary
entries, updating SharedContext, running health checks, etc.) lives elsewhere.
"""
from __future__ import annotations

from typing import Any, Dict, Optional
import logging
from pathlib import Path
import tempfile

from sandbox.container_manager import ContainerManager
from sandbox.host_cli import run_host_cli
from utils.docker_registry import native_docker_build, push_docker_image


logger = logging.getLogger(__name__)

_STATIC_APP_FILES = (
    (
        "index.html",
        """<!DOCTYPE html>
<html>
  <head>
    <meta charset=\"utf-8\" />
    <title>AppFactory Deploy Prototype</title>
    <link rel=\"stylesheet\" href=\"style.css\" />
  </head>
  <body>
    <main>
      <h1>AppFactory Deploy Prototype</h1>
      <p>If you can see this page, the deploy helper built and ran a trivial app.</p>
    </main>
  </body>
</html>
""",
        "index_html",
    ),
    (
        "style.css",
        """body { font-family: system-ui, -apple-system, BlinkMacSystemFont, sans-serif; background: #0f172a; color: #e5e7eb; display: flex; align-items: center; justify-content: center; height: 100vh; margin: 0; } main { text-align: center; padding: 2rem 3rem; border-radius: 0.75rem; background: rgba(15,23,42,0.9); box-shadow: 0 20px 40px rgba(15,23,42,0.6); } h1 { font-size: 1.8rem; margin-bottom: 0.75rem; } p { opacity: 0.85; }
""",
        "style_css",
    ),
    (
        "Dockerfile",
        """FROM python:3.11-slim
WORKDIR /app
COPY . .
EXPOSE 8000
CMD ["python", "-m", "http.server", "8000"]
""",
        "dockerfile",
    ),
)


def _tail(text: Optional[str], max_len: int = 500) -> str:
    """Return the last max_len characters of text (safe for None)."""
    if not text:
        return ""
    if len(text) <= max_len:
        return text
    return text[-max_len:]


class DeployHelper:
    """Static demo deploys: the page is written into the project's sandbox, and the
    image is built and pushed from a copy on the backend. Docker reachable from a
    sandbox would control every sandbox and image on the stand.

    It does **not** create Kubernetes resources or touch SharedContext directly;
    higher layers are responsible for that.
    """

    def __init__(self, container_manager: ContainerManager):
        self._cm = container_manager

    async def _write_static_app_files(
        self,
        project_id: str,
        app_dir: str = "deploy_static",
    ) -> Dict[str, Any]:
        """Write a minimal static app and Dockerfile into the container.

        Files are written under `/workdir/{app_dir}`.

        Returns a dict with at least:
        - ok: bool
        - diagnostics: Optional[dict]
        - details: list of step results
        """
        steps: list[Dict[str, Any]] = []

        # Ensure app directory exists
        mkdir_cmd = f"mkdir -p {app_dir}"
        result = await self._cm.execute_in_container(
            project_id,
            mkdir_cmd,
            cwd="/workdir",
        )
        steps.append({"step": "mkdir", "command": mkdir_cmd, **result})
        if int(result.get("exit_code", 1)) != 0:
            return {
                "ok": False,
                "diagnostics": {
                    "last_step": "dockerfile",
                    "failed_command": mkdir_cmd,
                    "stderr_tail": _tail(result.get("stderr", "")),
                },
                "details": steps,
            }

        # Write files
        file_specs = [
            (f"{app_dir}/{name}", content, label) for name, content, label in _STATIC_APP_FILES
        ]

        for path, content, label in file_specs:
            res = await self._cm.write_file_in_container(project_id, path, content)
            steps.append({"step": label, "path": path, **res})
            status = res.get("status")
            exit_code = res.get("exit_code")
            if (
                (status is not None and status != "success")
                or (exit_code is not None and int(exit_code) != 0)
            ):
                return {
                    "ok": False,
                    "diagnostics": {
                        "last_step": "dockerfile",
                        "failed_command": f"write_file:{path}",
                        "stderr_tail": _tail(
                            res.get("stderr")
                            or res.get("error")
                            or ""
                        ),
                    },
                    "details": steps,
                }

        return {"ok": True, "diagnostics": None, "details": steps}

    async def _build_and_push_core(
        self,
        image_ref: str,
        steps: list[Dict[str, Any]],
    ) -> Dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="deploy_static_") as build_dir:
            host_app_dir = Path(build_dir)
            for name, content, _ in _STATIC_APP_FILES:
                (host_app_dir / name).write_bytes(content.encode("utf-8"))
            host_build_cmd = f"docker build -t {image_ref} {host_app_dir}"
            host_build_res = await native_docker_build(run_host_cli, image_ref, str(host_app_dir))
        steps.append({"step": "build_host", "command": host_build_cmd, **host_build_res})
        if int(host_build_res.get("exit_code", 1)) != 0:
            return {
                "ok": False,
                "image_ref": None,
                "diagnostics": {
                    "last_step": "build",
                    "failed_command": host_build_cmd,
                    "stderr_tail": _tail(host_build_res.get("stderr", "")),
                },
                "steps": steps,
            }

        host_push_res = await push_docker_image(image_ref)
        steps.append({"step": "push_host", **host_push_res})
        if int(host_push_res.get("exit_code", 1)) != 0:
            return {
                "ok": False,
                "image_ref": None,
                "diagnostics": {
                    "last_step": "push",
                    "failed_command": host_push_res.get("command"),
                    "stderr_tail": _tail(host_push_res.get("stderr", "")),
                },
                "steps": steps,
            }

        return {"ok": True, "image_ref": image_ref, "diagnostics": None, "steps": steps}

    async def build_and_push_static_app(
        self,
        project_id: str,
        image_ref: str,
        app_dir: str = "deploy_static",
    ) -> Dict[str, Any]:
        """Build and push a trivial static app image for a project.

        Returns a dict suitable for feeding into DeploymentSummary.diagnostics:
        - ok: bool
        - image_ref: string (when ok)
        - diagnostics: Optional[dict] (when !ok)
        - steps: list of step results (mkdir/write/build/push)
        """
        steps: list[Dict[str, Any]] = []

        prep = await self._write_static_app_files(project_id, app_dir=app_dir)
        steps.append({"step": "prepare_static_app", **{k: v for k, v in prep.items() if k != "details"}})
        steps.extend(prep.get("details", []))
        if not prep.get("ok"):
            return {
                "ok": False,
                "image_ref": None,
                "diagnostics": prep.get("diagnostics"),
                "steps": steps,
            }

        return await self._build_and_push_core(image_ref, steps)

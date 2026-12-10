"""Serve a single HTML document from its own container on the prod cluster."""

from __future__ import annotations

import logging
import os
import re
import tempfile
import uuid
from pathlib import Path
from typing import Any, Dict, Optional

from deploy.build_helpers import docker_build_and_push, format_prod_image_ref
from deploy.dockerfile_templates import dockerfile_for_stack
from deploy.prod_redeploy import redeploy_image_prod

logger = logging.getLogger(__name__)

STATIC_HTML_PORT = 8000
STATIC_HTML_NAMESPACE = "AppFactory-apps"


def prod_deploy_enabled() -> bool:
    return os.getenv("DEPLOY_AGENT_PROD_ENABLED", "false").lower() == "true"


def static_html_service_name(project_id: str) -> str:
    # "r-" keeps the name DNS-1035 valid and apart from the app deploy's slug.
    return "r-" + (re.sub(r"[^a-z0-9]", "", project_id.lower())[:8] or "report")


def _outcome(
    status: str,
    *,
    url: Optional[str] = None,
    deployment_id: Optional[str] = None,
    error: Optional[str] = None,
) -> Dict[str, Any]:
    return {
        "status": status,
        "url": url,
        "deployment_id": deployment_id,
        "error": error,
    }


def _error_text(error: Any) -> Optional[str]:
    if not error:
        return None
    if not isinstance(error, dict):
        return str(error)
    tail = ((error.get("details") or {}).get("stderr_tail") or "").strip()
    message = str(error.get("message") or error.get("error") or "deploy failed")
    return f"{message}: {tail[:300]}" if tail else message


async def deploy_static_html(
    *,
    project_id: str,
    shared_context,
    event_emitter,
    html: bytes,
    namespace: str = STATIC_HTML_NAMESPACE,
) -> Dict[str, Any]:
    """Returns {status: succeeded|failed|skipped, url, deployment_id, error}."""
    if not prod_deploy_enabled():
        logger.warning(
            "[DEPLOY] project_id=%s — prod deploy disabled, static html not published",
            project_id,
        )
        return _outcome("skipped", error="prod deploy disabled")

    service_name = static_html_service_name(project_id)
    image_ref = format_prod_image_ref(service_name, uuid.uuid4().hex[:12], project_id)
    dockerfile, _ = dockerfile_for_stack(
        stack="static", details={}, port=STATIC_HTML_PORT
    )
    with tempfile.TemporaryDirectory(prefix="AppFactory-static-html-") as build_dir:
        root = Path(build_dir)
        (root / "index.html").write_bytes(html)
        (root / "Dockerfile").write_text(dockerfile, encoding="utf-8")
        pushed = await docker_build_and_push(root, image_ref)
    if not pushed["ok"]:
        diagnostics = pushed["diagnostics"]
        logger.warning(
            "[DEPLOY] project_id=%s image=%s step=%s — static html image not pushed",
            project_id,
            image_ref,
            diagnostics["last_step"],
        )
        tail = (diagnostics.get("stderr_tail") or "").strip()
        return _outcome(
            "failed", error=f"image {diagnostics['last_step']} failed: {tail}"
        )

    deployed = await redeploy_image_prod(
        project_id=project_id,
        shared_context=shared_context,
        event_emitter=event_emitter,
        namespace=namespace,
        service_name=service_name,
        image_ref=image_ref,
        port=STATIC_HTML_PORT,
    )
    deployment = deployed.get("deployment") or {}
    host = deployment.get("ingress_host") or ""
    return _outcome(
        deployed.get("deploy_status") or "failed",
        url=f"https://{host}/" if host else None,
        deployment_id=deployment.get("deployment_id"),
        error=_error_text(deployed.get("error")),
    )

"""The whole chain with an agent: a AppFactory API with a real LLM calls Semantic and Planning through MCP.

    bash mcp/shared_code/stand/stand.sh --system --script system_chain.py [--graph small|demo] [--jev stand|real|chat] [--seconds 900]

Needs the stand started with `--system` (Mongo and the AppFactory API). The LLM address and key come from `mcp/shared_code/stand/.env`
(OPENAI_BASE_URL, OPENAI_API_KEY; the model is SYSTEM_LLM_MODEL). The script is the operator: it starts Semantic and
Planning on fixed addresses, makes a tenant with an admin, registers both servers, imports the agent bundle of
examples/configurations/oil-gas, sends a project graph as the task and waits for the end. `small` is the six-work example built to map
cleanly, `demo` the 70-work project. Everything it saw is written under /out/system (project.json first); there is no
verdict, a person reads it.
"""

import argparse
import contextlib
import json
import os
import secrets
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE / "tests"))
sys.path.insert(0, str(HERE))

import demo_project  # noqa: E402
import stand  # noqa: E402
from AppFactory_client import AppFactoryClient, AppFactoryError  # noqa: E402

BUNDLE = HERE.parents[2] / "examples" / "configurations" / "oil-gas" / "oil-gas-mcp-bundle.json"
SMALL = HERE.parent / "samples" / "oil-gas" / "small"
SEMANTIC_ADDRESS, PLANNING_ADDRESS = "93.184.218.31", "93.184.218.32"  # in EXTERNAL_MCP_ENDPOINT_ALLOWLIST
TERMINAL = {"completed", "failed", "error", "cancelled", "stopped"}
TASK = (
    "Постройте расписание строительства по этому графу проекта. Граф передайте без изменений.\n\n"
    "Граф проекта (project-graph/v1):\n{graph}"
)


def log(message: str) -> None:
    print(f"[SYSTEM] {message}", flush=True)


def wait_for_AppFactory(url: str, email: str, password: str, seconds: float) -> AppFactoryClient:
    end = time.monotonic() + seconds
    while True:
        try:
            return AppFactoryClient(url, 30).login(email, password)
        except Exception as exc:
            if time.monotonic() > end:
                raise SystemExit(f"[SYSTEM] the AppFactory API did not answer login: {type(exc).__name__}")
            time.sleep(3)


def tenant_admin(root: AppFactoryClient, url: str) -> tuple[AppFactoryClient, str]:
    tenant = f"oilgas_{secrets.token_hex(3)}"
    email, password = f"{tenant}@example.test", secrets.token_urlsafe(16)
    root.create_tenant(tenant, f"Oil and gas {tenant}")
    root.create_user(email, password, tenant, role="tenant_admin")
    return AppFactoryClient(url, 60).login(email, password), tenant


def import_bundle(admin: AppFactoryClient, tenant: str, out: Path) -> str:
    bundle = json.loads(BUNDLE.read_text(encoding="utf-8"))
    body = {"bundle": bundle, "target_tenant_id": tenant}
    dry = admin.request("POST", "/api/admin/config-bundle/dry-run", json=body)
    applied = admin.request("POST", "/api/admin/config-bundle/apply", json=body)
    (out / "bundle-import.json").write_text(json.dumps({"dry_run": dry, "apply": applied}, ensure_ascii=False, indent=1))
    workflow = bundle["items"]["workflows"][0]
    return workflow.get("_id") or workflow.get("id") or workflow["name"]


def agent_result(project: dict) -> object:
    """The agent's final answer: the project API keeps it only in the pending output-gate approval."""
    for approval in project.get("pending_approvals") or []:
        output = ((approval.get("data") or {}).get("agent_result") or {}).get("output") or {}
        if "final_output" in output:
            return output["final_output"]
    return None


def save_s3(out: Path) -> None:
    """Copy the chain's S3 outputs (mapped graph, planning table, schedule) to `out` and log a summary."""
    s3 = stand.s3_client()
    for logical in ("artifacts", "results"):
        bucket = stand.BUCKETS[logical]
        for entry in s3.list_objects_v2(Bucket=bucket).get("Contents", []):
            target = out / "s3" / bucket / entry["Key"]
            target.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(bucket, entry["Key"], str(target))
            log(f"s3://{bucket}/{entry['Key']} ({entry['Size']} bytes)")
            if target.suffix == ".json":
                try:
                    document = json.loads(target.read_text(encoding="utf-8"))
                except ValueError:
                    continue
                if isinstance(document, dict) and "project_end_date" in document:
                    log(
                        f"schedule: {len(document.get('works', []))} works, "
                        f"{document.get('project_start_date')} .. {document.get('project_end_date')}"
                    )


def run_project(admin: AppFactoryClient, workflow: str, prompt: str, seconds: float) -> dict:
    started = admin.start_project(prompt, workflow)
    project_id = started["project_id"]
    log(f"project {project_id} started")
    end, last = time.monotonic() + seconds, None
    while time.monotonic() < end:
        project = admin.project(project_id)
        state = (project.get("status"), project.get("current_phase"))
        if state != last:
            log(f"status={state[0]} phase={state[1]}")
            last = state
        if state[0] in TERMINAL:
            return project
        time.sleep(3)
    log(f"no end after {seconds:.0f} s: the last state is saved")
    return admin.project(project_id)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--graph", choices=("small", "demo"), default="small")
    parser.add_argument("--jev", choices=("stand", "real", "chat"), default="stand")
    parser.add_argument("--seconds", type=float, default=900)
    args = parser.parse_args()
    out = Path(os.environ.get("STAND_RESULTS_DIR", "/out")) / "system"
    out.mkdir(parents=True, exist_ok=True)
    url, model = os.environ["AppFactory_URL"], os.environ.get("SYSTEM_LLM_MODEL", "").strip()

    env_choice = os.environ.get("SEMANTIC_CHOICE_API", "").strip().lower()
    use_chat = args.jev == "chat" or (args.jev == "stand" and env_choice == "chat")
    live = args.jev in ("real", "chat")
    s3 = stand.s3_client()
    for bucket in stand.BUCKETS.values():
        s3.create_bucket(Bucket=bucket)
    if args.graph == "small":
        graph = json.loads((SMALL / "graph.json").read_text(encoding="utf-8"))
        catalog = json.loads((SMALL / "normative-catalog.json").read_text(encoding="utf-8"))
    else:
        graph, catalog = demo_project.graph(), demo_project.catalog("en" if live else "ru")
    catalog_file = out / "catalog.json"
    catalog_file.write_text(json.dumps(catalog, ensure_ascii=False), encoding="utf-8")
    files = {"SEMANTIC_NORMATIVE_CATALOG": catalog_file, "PLANNING_NORMATIVE_CATALOG": catalog_file}
    semantic_env = stand.semantic_chat_env() if (not live and use_chat) else stand.semantic_env()
    if live and use_chat:
        required = ("CHAT_API_KEY", "CHAT_BASE_URL", "CHAT_MODEL")
        missing = [name for name in required if not os.environ.get(name, "").strip()]
        if missing:
            raise SystemExit(f"chat mode needs {', '.join(missing)} in mcp/shared_code/stand/.env")
        semantic_env.update(
            SEMANTIC_CHOICE_API="chat",
            CHAT_API_KEY=os.environ["CHAT_API_KEY"],
            CHAT_BASE_URL=os.environ["CHAT_BASE_URL"],
            CHAT_MODEL=os.environ["CHAT_MODEL"],
            TYPESAFE_API_KEY="",
        )
    elif live:
        key = os.environ.get("TYPESAFE_API_KEY", "")
        if not key:
            raise SystemExit("--jev real needs TYPESAFE_API_KEY in mcp/shared_code/stand/.env")
        semantic_env.update(TYPESAFE_API_KEY=key, TYPESAFE_BASE_URL=os.environ["TYPESAFE_BASE_URL"])
    if live:
        for name in ("JEV_MODEL", "JEV_MIN_CONFIDENCE", "JEV_OPTIONS_PER_CALL", "JEV_CONCURRENCY"):
            if os.environ.get(name):
                semantic_env[name] = os.environ[name]
    planning_env = stand.planning_env()
    logs = out / "service-logs"
    logs.mkdir(exist_ok=True)

    log("waiting for the AppFactory API")
    root = wait_for_AppFactory(url, os.environ["AppFactory_ROOT_EMAIL"], os.environ["AppFactory_ROOT_PASSWORD"], 240)
    with contextlib.ExitStack() as stack:
        semantic = stack.enter_context(
            stand.running("semantic", semantic_env, logs, start_timeout=120.0, name="system", internet=live,
                          address=SEMANTIC_ADDRESS, files=files)
        )
        planning = stack.enter_context(
            stand.running("planning", planning_env, logs, start_timeout=120.0, name="system", address=PLANNING_ADDRESS, files=files)
        )
        admin, tenant = tenant_admin(root, url)
        log(f"tenant {tenant}: registering the servers")
        admin.register_http_servers({"oil-gas-semantic": semantic.url, "oil-gas-planning": planning.url})
        tools = admin.mcp_tools()
        wanted = {"oil-gas-semantic.map_project_graph", "oil-gas-planning.schedule_project"}
        if not wanted <= set(tools):
            raise SystemExit(f"[SYSTEM] the agent's tools are not registered: {sorted(wanted - set(tools))}")
        workflow = import_bundle(admin, tenant, out)
        if model:
            admin.update_agent("oil_gas_field_agent", model=model)
        log(f"bundle imported, workflow {workflow}, agent model {model or 'gpt-5-mini (bundle default)'}")
        prompt = TASK.format(graph=json.dumps(graph, ensure_ascii=False))
        try:
            project = run_project(admin, workflow, prompt, args.seconds)
        except AppFactoryError as exc:
            raise SystemExit(f"[SYSTEM] the AppFactory API refused: {exc}")
    result = agent_result(project)
    log("agent result: " + (json.dumps(result, ensure_ascii=False)[:1500] if result is not None else "none"))
    save_s3(out)
    (out / "project.json").write_text(json.dumps(project, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    log(f"final status={project.get('status')} phase={project.get('current_phase')}; written to {out}/project.json")


if __name__ == "__main__":
    main()

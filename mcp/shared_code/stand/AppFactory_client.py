"""HTTP client for the AppFactory API: ordinary login and ordinary routes, no auth shortcuts."""

import json

import requests


class AppFactoryError(Exception):
    """A non-2xx answer; tests assert the exact status, not just that something failed."""

    def __init__(self, status, detail):
        super().__init__(f"{status}: {detail}")
        self.status = status
        self.detail = detail


class AppFactoryClient:
    def __init__(self, base_url, timeout):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._session = requests.Session()

    def close(self):
        self._session.close()

    def request(self, method, path, **kwargs):
        response = self._session.request(
            method, self.base_url + path, timeout=self.timeout, **kwargs
        )
        if not response.ok:
            try:
                detail = response.json().get("detail", response.text)
            except ValueError:
                detail = response.text
            raise AppFactoryError(response.status_code, detail)
        return response.json() if response.content else None

    def login(self, email, password):
        tokens = self.request(
            "POST", "/api/auth/login", json={"email": email, "password": password}
        )
        self._session.headers["Authorization"] = f"Bearer {tokens['access_token']}"
        return self

    def create_tenant(self, tenant_id, name):
        return self.request("POST", "/api/tenants/", json={"id": tenant_id, "name": name})

    def delete_tenant(self, tenant_id):
        return self.request("DELETE", f"/api/tenants/{tenant_id}")

    def create_user(self, email, password, tenant_id, role):
        return self.request(
            "POST",
            "/api/auth/users",
            json={
                "email": email,
                "name": email.split("@")[0],
                "password": password,
                "role": role,
                "tenant_id": tenant_id,
            },
        )

    def discover(self, server_id, endpoint):
        return self.request(
            "POST",
            "/api/configurations/tools/mcp-servers/discover",
            json={"server_id": server_id, "endpoint": endpoint, "mode": "streamable-http"},
        )

    def register_http_servers(self, servers):
        """Register {server_id: url} the way the admin UI does: a Cursor `mcp.json` import."""
        entries = {
            server_id: {"url": url, "transport": "streamable-http"}
            for server_id, url in servers.items()
        }
        return self.request(
            "PUT",
            "/api/configurations/tools/mcp-servers/cursor-json",
            json={"cursor_json": json.dumps({"mcpServers": entries})},
        )

    def mcp_tools(self):
        """MCP tools visible to this caller, keyed by public id `server.rpc_name`.

        Only built-ins are in the general list. A document's `name` is the wire name (`wc_...`), not the grant id."""
        tools = self.request("GET", "/api/configurations/mcp-tools/")
        return {
            f"{tool['mcp_server']}.{tool.get('rpc_name') or tool['name']}".lower(): tool
            for tool in tools
            if tool.get("source") == "mcp_server"
        }

    def create_agent(self, agent_id, system_prompt, allowed_mcp_tools=(), **fields):
        """A tenant agent that can run in a one-node workflow; `fields` override any configuration field."""
        body = {
            "id": agent_id,
            "type": agent_id,
            "name": agent_id,
            "system_prompt": system_prompt,
            "allowed_mcp_tools": list(allowed_mcp_tools),
            "use_streaming": False,
            **fields,
        }
        return self.request("POST", "/api/configurations/agents/", json=body)

    def get_agent(self, agent_id):
        return self.request("GET", f"/api/configurations/agents/{agent_id}")

    def update_agent(self, agent_id, **fields):
        return self.request("PUT", f"/api/configurations/agents/{agent_id}", json=fields)

    def delete_agent(self, agent_id):
        return self.request("DELETE", f"/api/configurations/agents/{agent_id}")

    def create_workflow(self, workflow_id, agent_id, task_type="work"):
        """start -> one phase run by `agent_id` (selected directly, no auction) -> end."""
        body = {
            "id": workflow_id,
            "name": workflow_id,
            "execution_mode": "static",
            "nodes": [
                {"id": "start", "type": "start"},
                {
                    "id": "work",
                    "type": "phase",
                    "task_type": task_type,
                    "description": "Do the task with the agent's tools",
                    "agent_selection": "direct",
                    "agent_type": agent_id,
                    "phase_label": "execution",
                },
                {"id": "end", "type": "end"},
            ],
            "edges": [{"from": "start", "to": "work"}, {"from": "work", "to": "end"}],
        }
        return self.request("POST", "/api/configurations/workflows/", json=body)

    def delete_workflow(self, workflow_id):
        return self.request("DELETE", f"/api/configurations/workflows/{workflow_id}")

    def start_project(self, prompt, workflow_id):
        return self.request(
            "POST",
            "/api/projects",
            json={"user_prompt": prompt, "workflow_id": workflow_id, "approval_mode": "auto"},
        )

    def project(self, project_id):
        return self.request("GET", f"/api/projects/{project_id}")

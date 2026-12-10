import hmac
import logging
import os
from typing import Annotated, Any

from mcp.server.fastmcp import FastMCP
from pydantic import PositiveInt, StringConstraints
from starlette.datastructures import Headers
from starlette.responses import JSONResponse

from .client import DataMall, allowed
from .settings import Profile

Name = Annotated[
    str, StringConstraints(strip_whitespace=True, min_length=1, max_length=256)
]


def create_server(
    profile: Profile, *, user_token: str, group_token: str, transport=None
):
    client = DataMall(profile, user_token, group_token, transport)
    mcp = FastMCP("datamall", host="0.0.0.0", stateless_http=True, json_response=True)
    models = ", ".join(profile.models)
    calculations = ", ".join(profile.calculations)
    services = ", ".join(profile.services)

    @mcp.tool(
        description="Upload a ZIP from an attachment_presign_get URL. Keep the returned dataset_id."
    )
    async def upload_dataset(source_url: str, name: Name) -> dict[str, Any]:
        return await client.upload(source_url, name)

    @mcp.tool(
        description="Copy the original DataMall ZIP to an attachment_presign_put URL signed for application/zip."
    )
    async def download_dataset(
        dataset_id: PositiveInt, destination_url: str
    ) -> dict[str, Any]:
        return await client.dataset(dataset_id, destination_url)

    @mcp.tool(
        description=f"Verify the configured weights member and copy its ZIP to an application/zip PUT URL. Models: {models}"
    )
    async def get_model_weights(model: Name, destination_url: str) -> dict[str, Any]:
        artifact = allowed(profile.models, model, "model")
        result = await client.dataset(artifact.dataset_id, destination_url, artifact)
        return {
            **result,
            "model": model,
            "member": artifact.member,
            "sha256": artifact.sha256,
        }

    @mcp.tool(
        description=f"Share a dataset with this DataMall project and submit one CPU run. Calculations: {calculations}"
    )
    async def start_calculation(
        calculation: Name, dataset_id: PositiveInt
    ) -> dict[str, Any]:
        return await client.start(calculation, dataset_id)

    @mcp.tool(description="Read the current DataMall execution status by execution_id.")
    async def calculation_status(execution_id: PositiveInt) -> dict[str, Any]:
        return await client.status(execution_id)

    @mcp.tool(
        description="Copy a successful execution's result ZIP to an attachment_presign_put URL signed for application/zip."
    )
    async def download_calculation_result(
        execution_id: PositiveInt, destination_url: str
    ) -> dict[str, Any]:
        return await client.output(execution_id, destination_url)

    @mcp.tool(
        description=f"Create or update a configured MCP service in the DataMall project. Services: {services}"
    )
    async def place_service(service: Name) -> dict[str, Any]:
        return await client.service(service, place=True)

    @mcp.tool(
        description=f"Read the DataMall state of a configured MCP service. Services: {services}"
    )
    async def service_status(service: Name) -> dict[str, Any]:
        return await client.service(service, place=False)

    return mcp


class RequireProfileToken:
    def __init__(self, app, token):
        self.app = app
        self.expected = f"Bearer {token}".encode()

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            authorization = Headers(scope=scope).get("authorization", "").encode()
            if not hmac.compare_digest(authorization, self.expected):
                await JSONResponse({"error": "Unauthorized"}, status_code=401)(
                    scope, receive, send
                )
                return
        await self.app(scope, receive, send)


def create_app(profile, *, access_token, user_token, group_token, transport=None):
    if not access_token or not access_token.strip():
        raise ValueError("Configure MCP_ACCESS_TOKEN")
    server = create_server(
        profile, user_token=user_token, group_token=group_token, transport=transport
    )
    app = server.streamable_http_app()
    app.add_middleware(RequireProfileToken, token=access_token)
    return app


def app_from_env():
    logging.getLogger("httpx").setLevel(logging.WARNING)
    profile = Profile.model_validate_json(os.environ["DATAMALL_PROFILE_JSON"])
    return create_app(
        profile,
        access_token=os.environ["MCP_ACCESS_TOKEN"],
        user_token=os.environ["DATAMALL_USER_TOKEN"],
        group_token=os.environ["DATAMALL_GROUP_TOKEN"],
    )

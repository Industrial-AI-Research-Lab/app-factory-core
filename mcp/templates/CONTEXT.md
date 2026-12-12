# MCP server templates

Copyable MCP package sheets for Discover, Docker, and Import from ZIP. Vocabulary for wrap and files-by-URL lives here so wrap agents and template authors share one language.

## Language

**Sheet**:
A self-contained directory that becomes an MCP server package (Dockerfile, sources, smoke, README), copied as a unit for local compose or ZIP import.
_Avoid_: template (unqualified), sample, demo folder

**Wrap**:
A thin MCP server over upstream library or repo sources: transport, tools, env, and file transfer — without rewriting the library.
_Avoid_: adapter (unless meta-adapter product), proxy, wrapper service

**Frozen path**:
A file in a sheet that the wrap agent must not edit (bootstrap, signed IO, Dockerfile transport).
_Avoid_: protected, read-only (OS sense)

**Editable tools module**:
The single module where the wrap agent registers MCP tools.
_Avoid_: plugin folder, extensions directory

**Vendor slot**:
Directory inside the sheet for upstream repository sources copied into the image.
_Avoid_: third_party (generic), libs dump

**Signed IO**:
HTTP GET/PUT of object bytes via time-limited URLs with origin allowlist, no redirects, size limit, optional sha256, retries.
_Avoid_: S3 SDK transfer, attachment API

**Files by URL**:
Tool inputs and outputs that are object URLs (and metadata), not file bytes in the chat transcript.
_Avoid_: inline attachment, base64 tool result

**/ping**:
HTTP liveness route used by compose healthchecks and AppFactory container warmup; not an MCP session check.
_Avoid_: healthz (unless a legacy http leaf), MCP ping method

**MODEL bootstrap**:
Optional download of a weight or archive file from env URL before the process binds its HTTP port.
_Avoid_: model registry sync, cold-start cache volume

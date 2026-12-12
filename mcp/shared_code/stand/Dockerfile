# Test client of the stand; starts the services under test as sibling containers through the Docker socket (trusted code only).
FROM docker:28-cli AS docker-cli

FROM python:3.11-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/test-root:/test-root/mcp/shared_code TMPDIR=/tmp HOME=/tmp XDG_CACHE_HOME=/tmp/cache
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY mcp/shared_code/stand/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY mcp/shared_code/conftest.py mcp/shared_code/pytest.ini /test-root/mcp/shared_code/
COPY mcp/shared_code/mcp_transport /test-root/mcp/shared_code/mcp_transport/
COPY mcp/shared_code/test_support /test-root/mcp/shared_code/test_support/
COPY mcp/shared_code/stand /test-root/mcp/shared_code/stand/
COPY docs/contracts/mcp /test-root/docs/contracts/mcp/
COPY mcp/shared_code/samples/oil-gas /test-root/mcp/shared_code/samples/oil-gas/
COPY examples/configurations/oil-gas/oil-gas-mcp-bundle.json /test-root/examples/configurations/oil-gas/
COPY mcp/semantic-mapping/scripts /test-root/mcp/semantic-mapping/scripts/
COPY mcp/semantic-mapping/server/src /test-root/mcp/semantic-mapping/server/src/
COPY mcp/planning/scripts /test-root/mcp/planning/scripts/
COPY mcp/planning/server/src /test-root/mcp/planning/server/src/
COPY mcp/works-csv/scripts /test-root/mcp/works-csv/scripts/
COPY mcp/works-csv/server/src /test-root/mcp/works-csv/server/src/
WORKDIR /test-root/mcp/shared_code/stand
ENTRYPOINT ["python", "container_run.py"]

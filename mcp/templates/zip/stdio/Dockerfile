FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
ENV PYTHONPATH=/app/src

# AppFactory mode: stdio — no EXPOSE / published port.
# Explicit --transport stdio for ZIP Dockerfile preflight heuristics.
CMD ["python", "-m", "hello_world_mcp", "--transport", "stdio"]

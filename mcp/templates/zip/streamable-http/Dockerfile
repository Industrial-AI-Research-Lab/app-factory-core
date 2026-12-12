FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
ENV PYTHONPATH=/app/src
ENV PORT=8080

EXPOSE 8080

# AppFactory ZIP preflight → suggested_mode: streamable-http
CMD ["python", "-m", "hello_world_mcp", "--transport", "streamable-http"]

FROM python:3.11-slim AS runtime
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src
COPY requirements.lock .
RUN pip install --no-cache-dir uv==0.13.7 \
    && uv pip install --system --no-cache -r requirements.lock \
    && uv pip check
COPY src/ ./src/
COPY smoke.py .
USER 65532:65532
EXPOSE 8080
CMD ["uvicorn", "protollm_text.server:app_from_env", "--factory", "--host", "0.0.0.0", "--port", "8080"]

FROM runtime AS test
COPY tests/ ./tests/
ENV PYTEST_DISABLE_PLUGIN_AUTOLOAD=1
CMD ["python", "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests"]

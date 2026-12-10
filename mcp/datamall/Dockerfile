FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY datamall/*.py datamall/
USER nobody
EXPOSE 8080
CMD ["uvicorn", "datamall.server:app_from_env", "--factory", "--host", "0.0.0.0", "--port", "8080"]

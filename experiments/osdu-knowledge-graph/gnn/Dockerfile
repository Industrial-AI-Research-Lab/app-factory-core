FROM python:3.12.14-slim

WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY . /app/gnn/
EXPOSE 8080
CMD ["python", "-m", "gnn.server"]

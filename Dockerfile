# Image de l'API simulee (et utilisable pour executer la CLI / le dashboard)
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "shoppulse", "api", "--host", "0.0.0.0", "--port", "8000"]

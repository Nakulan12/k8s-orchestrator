FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY controller/ ./controller/
COPY dashboard/ ./dashboard/
ENV PYTHONUNBUFFERED=1
ENV DECISIONS_DB_PATH=/data/decisions.db
RUN mkdir -p /data
EXPOSE 8000
CMD ["uvicorn", "controller.api:app", "--host", "0.0.0.0", "--port", "8000"]

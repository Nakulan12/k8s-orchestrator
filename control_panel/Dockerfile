FROM python:3.11-slim
WORKDIR /app
COPY control_panel/ ./control_panel/
RUN pip install --no-cache-dir fastapi uvicorn httpx kubernetes pydantic
EXPOSE 8000
CMD ["uvicorn", "control_panel.app:app", "--host", "0.0.0.0", "--port", "8000"]

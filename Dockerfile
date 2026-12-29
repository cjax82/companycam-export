# Build on the PC for the Synology (x86):  docker build --platform linux/amd64 -t 82jax/companycam-export:latest .
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 TZ=America/New_York EXPORT_DIR=/export
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY export.py .
VOLUME ["/export"]
ENTRYPOINT ["python", "-u", "/app/export.py"]

@echo off
REM Lance l'infrastructure (Kafka, MinIO) puis la plateforme web sur http://localhost:8000
cd /d %~dp0
docker compose up -d
set PYTHONIOENCODING=utf-8
.venv\Scripts\python -m uvicorn app.backend.main:app --host 127.0.0.1 --port 8000

FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY backend/requirements.runtime.txt .
RUN pip install --no-cache-dir -r requirements.runtime.txt

COPY backend/ .
COPY lakehouse/api_models/__init__.py lakehouse/api_models/__init__.py
COPY lakehouse/spark/pagination.py lakehouse/spark/pagination.py

RUN useradd --create-home --uid 10001 appuser \
    && chown -R appuser:appuser /app

USER appuser

EXPOSE 8000

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm -f /tmp/requirements.txt

COPY app/ /app/

EXPOSE 8501

CMD ["streamlit", "run", "/app/main.py", "--server.port=8501", "--server.address=0.0.0.0", "--server.headless=true"]

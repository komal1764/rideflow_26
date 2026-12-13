FROM python:3.11-slim
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends libgomp1 && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common common
COPY sim sim
COPY stream stream
COPY batch batch
COPY api api
COPY qa qa
ENV PYTHONUNBUFFERED=1 PYTHONPATH=/app

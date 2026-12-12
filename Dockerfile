FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN mkdir -p /data /app/data

EXPOSE 8080

CMD ["sh", "-c", "gunicorn --worker-class gthread --threads 4 --workers 1 --timeout 180 --bind 0.0.0.0:${PORT:-8080} app:app"]

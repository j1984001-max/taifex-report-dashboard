FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PORT=8000

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY server.py taifex_calendar.py foreign_levels.py daily_watch.py us_market.py index.html ./
COPY snapshots ./snapshots

EXPOSE 8000

CMD ["python", "server.py"]

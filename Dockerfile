FROM python:3.13-slim

WORKDIR /app

COPY requirements-analysis.txt .
RUN pip install --no-cache-dir -r requirements-analysis.txt

COPY anpa ./anpa
COPY tests ./tests
COPY docs ./docs
COPY README.md Makefile ./

CMD ["python", "-m", "anpa.demo", "--topology", "grid", "--nodes", "10", "--seed", "1", "--log-level", "info", "--log-format", "text"]
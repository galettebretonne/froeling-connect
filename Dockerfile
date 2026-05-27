FROM python:3.13-slim

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src/ src/
COPY boiler_collector.py ./run.py

RUN pip install --no-cache-dir .

CMD ["python", "run.py"]

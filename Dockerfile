# datalake su Railway: API del dashboard + desk COT/Equity + raccolta (src/datalake/servizio.py).
# I dati vanno sul volume montato in /data (DATALAKE_DATA_ROOT).
FROM python:3.13-slim
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 POETRY_VIRTUALENVS_CREATE=false POETRY_NO_INTERACTION=1 \
    DATALAKE_DATA_ROOT=/data
RUN pip install "poetry==2.5.2"
WORKDIR /app
COPY pyproject.toml poetry.lock README.md ./
RUN poetry install --only main,dashboard,desk,geo --no-root
COPY src ./src
COPY applications ./applications
COPY workflow.yaml ./
RUN poetry install --only main,dashboard,desk,geo
CMD ["python", "-m", "datalake.servizio"]

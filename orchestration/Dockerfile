FROM python:3.12-slim
RUN pip install --no-cache-dir dagster dagster-webserver clickhouse-connect
WORKDIR /app
ENV DAGSTER_HOME=/dagster_home
RUN mkdir -p /dagster_home
COPY definitions.py .
CMD ["dagster", "dev", "-h", "0.0.0.0", "-p", "3000", "-f", "definitions.py"]

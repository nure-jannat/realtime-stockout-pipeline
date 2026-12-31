FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka boto3
COPY archive.py /app/archive.py
CMD ["python", "/app/archive.py"]

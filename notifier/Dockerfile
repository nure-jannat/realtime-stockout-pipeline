FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka
COPY notify.py /app/notify.py
CMD ["python", "/app/notify.py"]

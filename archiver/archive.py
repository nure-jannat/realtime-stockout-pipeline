import time, uuid
import boto3
from botocore import UNSIGNED
from botocore.config import Config
from confluent_kafka import Consumer

s3 = boto3.client("s3", endpoint_url="http://seaweedfs:8333",
                  region_name="us-east-1", config=Config(signature_version=UNSIGNED))
try:
    s3.create_bucket(Bucket="raw")
except s3.exceptions.ClientError:
    pass                                    # bucket already exists

consumer = Consumer({"bootstrap.servers": "kafka:29092", "group.id": "archiver",
                     "auto.offset.reset": "earliest", "enable.auto.commit": False})
consumer.subscribe(["orders", "returns", "restocks"])

batches, count, started = {}, 0, time.time()
while True:
    msg = consumer.poll(1.0)
    if msg is not None and not msg.error():
        batches.setdefault(msg.topic(), []).append(msg.value())
        count += 1
    if count and (count >= 5000 or time.time() - started > 30):
        for topic, rows in batches.items():
            key = f"{topic}/{time.strftime('%Y-%m-%d')}/{uuid.uuid4()}.jsonl"
            s3.put_object(Bucket="raw", Key=key, Body=b"\n".join(rows))
            print(f"saved {len(rows)} rows to {key}", flush=True)
        consumer.commit(asynchronous=False)  # only after the upload succeeds
        batches, count, started = {}, 0, time.time()

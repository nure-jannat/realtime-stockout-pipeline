import json
from confluent_kafka import Consumer

consumer = Consumer({"bootstrap.servers": "kafka:29092",
                     "group.id": "notifier",
                     "auto.offset.reset": "latest"})
consumer.subscribe(["alerts"])
active = set()

while True:
    msg = consumer.poll(1.0)
    if msg is None or msg.error():
        continue
    product = msg.key().decode()
    if msg.value() is None:                  # stock is back above the limit
        if product in active:
            active.remove(product)
            print(f"RECOVERED: {product}", flush=True)
    elif product not in active:
        active.add(product)
        stock = json.loads(msg.value())["stock"]
        print(f"LOW STOCK: {product} has {stock} units left", flush=True)

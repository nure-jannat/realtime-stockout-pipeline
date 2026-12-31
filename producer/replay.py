import heapq, json, time
from datetime import timedelta
import pandas as pd
from confluent_kafka import Producer

SPEED = 3600                  # 1 real second = 1 hour of data
INITIAL_STOCK, REORDER_AT, REORDER_QTY = 200, 50, 300
LEAD_TIME = timedelta(days=2)

df = pd.read_excel("data/online_retail_II.xlsx", sheet_name="Year 2009-2010",
                   dtype={"Invoice": str, "StockCode": str})
df = df[df.StockCode.str.match(r"^\d", na=False)]      # skip postage, fees etc.
df = df.sort_values("InvoiceDate", kind="stable")

producer = Producer({"bootstrap.servers": "localhost:9092"})
stock, pending, on_order, previous = {}, [], set(), None

def send(topic, event):
    producer.produce(topic, key=event["product_id"], value=json.dumps(event))
    producer.poll(0)

for i, row in enumerate(df.itertuples()):
    now, pid, qty = row.InvoiceDate, row.StockCode, int(row.Quantity)
    cancelled = row.Invoice.startswith("C")
    if qty == 0 or (qty < 0 and not cancelled):        # manual adjustments
        continue
    if previous is not None:
        # cap the wait so nights and weekends don't stall the replay
        time.sleep(min((now - previous).total_seconds() / SPEED, 2))
    previous = now

    while pending and pending[0][0] <= now:            # deliveries that are due
        due, p, q = heapq.heappop(pending)
        stock[p] += q
        on_order.discard(p)
        send("restocks", {"event_id": f"R-{p}-{due.isoformat()}", "product_id": p,
                          "quantity": q, "event_time": due.isoformat()})

    send("returns" if cancelled else "orders",
         {"event_id": f"{row.Invoice}-{i}", "product_id": pid,
          "quantity": abs(qty), "price": float(row.Price),
          "event_time": now.isoformat()})

    stock[pid] = stock.get(pid, INITIAL_STOCK) - qty   # a return adds stock back
    if stock[pid] <= REORDER_AT and pid not in on_order:
        heapq.heappush(pending, (now + LEAD_TIME, pid, REORDER_QTY))
        on_order.add(pid)

producer.flush()
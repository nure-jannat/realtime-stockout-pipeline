CREATE TABLE events (
  event_id STRING,
  product_id STRING,
  quantity INT,
  topic STRING METADATA VIRTUAL,
  pt AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'orders;returns;restocks',
  'properties.bootstrap.servers' = 'kafka:29092',
  'properties.group.id' = 'flink-stockout',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE alerts (
  product_id STRING,
  stock BIGINT,
  PRIMARY KEY (product_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'alerts',
  'properties.bootstrap.servers' = 'kafka:29092',
  'key.format' = 'raw',
  'value.format' = 'json'
);

INSERT INTO alerts
SELECT product_id,
       200 + SUM(CAST(IF(topic = 'orders', -quantity, quantity) AS BIGINT))
FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY topic, event_id ORDER BY pt) AS rn
  FROM events
) e
WHERE rn = 1
GROUP BY product_id
HAVING 200 + SUM(CAST(IF(topic = 'orders', -quantity, quantity) AS BIGINT)) <= 50;

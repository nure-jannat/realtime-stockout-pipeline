CREATE TABLE retail.alerts_queue (product_id String, stock Int64)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:29092',
         kafka_topic_list = 'alerts',
         kafka_group_name = 'clickhouse-alerts',
         kafka_format = 'JSONEachRow';

CREATE TABLE retail.alert_history (
    received_at DateTime DEFAULT now(),
    product_id String,
    stock Int64
) ENGINE = MergeTree
ORDER BY (product_id, received_at);


CREATE MATERIALIZED VIEW retail.alerts_mv TO retail.alert_history AS
SELECT product_id, stock FROM retail.alerts_queue;
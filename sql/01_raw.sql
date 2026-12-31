CREATE TABLE retail.events_queue (
    event_id String,
    product_id String,
    quantity Int32,
    price Float64,
    event_time String
) ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:29092',
         kafka_topic_list = 'orders,returns,restocks',
         kafka_group_name = 'clickhouse-raw',
         kafka_format = 'JSONEachRow';

CREATE TABLE retail.events (
    event_type LowCardinality(String),
    event_id String,
    product_id String,
    quantity Int32,
    price Float64,
    event_time DateTime('UTC')
) ENGINE = ReplacingMergeTree
ORDER BY (event_type, product_id, event_id);

CREATE MATERIALIZED VIEW retail.events_mv TO retail.events AS
SELECT _topic AS event_type, event_id, product_id, quantity, price,
       parseDateTimeBestEffort(event_time, 'UTC') AS event_time
FROM retail.events_queue;

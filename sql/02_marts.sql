CREATE OR REPLACE VIEW retail.stock_status AS
WITH (SELECT max(event_time) FROM retail.events) AS latest
SELECT
    product_id,
    200 - sumIf(quantity, event_type = 'orders')
        + sumIf(quantity, event_type IN ('returns', 'restocks')) AS stock,
    sumIf(quantity, event_type = 'orders'
          AND event_time > latest - INTERVAL 7 DAY) / 7 AS daily_sales,
    if(daily_sales > 0, greatest(stock, 0) / daily_sales, NULL) AS days_left
FROM retail.events FINAL
GROUP BY product_id;

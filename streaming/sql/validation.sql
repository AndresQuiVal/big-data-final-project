-- =============================================================================
-- Validation queries: read back what the streaming consumer persisted.
--   docker exec -it postgres-delivery psql -U delivery_app -d food_delivery -f /dev/stdin < sql/validation.sql
-- or run them one by one in psql / Adminer. In psql, end a query with \watch 5
-- instead of ; to refresh it every 5 seconds while the producer is running.
-- =============================================================================

-- 1. Orders by current status (changes live while the pipeline runs)
SELECT status, COUNT(*) AS orders, ROUND(SUM(order_total), 2) AS order_value
FROM orders
GROUP BY status
ORDER BY orders DESC;

-- 2. Sales, ticket and cancellation rate per zone over the last 10 minutes (tumbling windows)
SELECT zone,
       SUM(orders_placed)                                                        AS orders,
       SUM(gross_sales)                                                          AS gross_sales,
       ROUND(SUM(gross_sales) / NULLIF(SUM(orders_placed), 0), 2)                AS avg_ticket,
       ROUND(100.0 * SUM(orders_cancelled) / NULLIF(SUM(orders_placed), 0), 1)  AS cancel_rate_pct
FROM zone_metrics_1m
WHERE window_start >= now() - INTERVAL '10 minutes'
GROUP BY zone
ORDER BY gross_sales DESC;

-- 3. Last minute windows written by Spark (one row per zone and minute)
SELECT window_start, window_end, zone, orders_placed, orders_delivered, orders_cancelled, gross_sales, updated_at
FROM zone_metrics_1m
ORDER BY window_start DESC, zone
LIMIT 16;

-- 4. Delivery time per zone (stream-stream join PLACED x DELIVERED)
SELECT zone,
       COUNT(*)                                                                    AS delivered,
       ROUND(AVG(delivery_seconds), 1)                                             AS avg_seconds,
       ROUND(PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY delivery_seconds)::numeric, 1) AS p90_seconds,
       ROUND(AVG(distance_km), 2)                                                  AS avg_km
FROM deliveries
GROUP BY zone
ORDER BY avg_seconds DESC;

-- 5. Sales by cuisine in the most recent complete 5-minute sliding window
SELECT r.cuisine,
       SUM(m.orders_placed)  AS orders,
       SUM(m.gross_sales)    AS gross_sales,
       ROUND(AVG(m.avg_items), 2) AS avg_items
FROM restaurant_metrics_5m m
JOIN restaurants r USING (restaurant_id)
WHERE m.window_end = (SELECT MAX(window_end) FROM restaurant_metrics_5m WHERE window_end <= now())
GROUP BY r.cuisine
ORDER BY gross_sales DESC;

-- 6. Top 5 restaurants by sales over all windows ending in the last 10 minutes
SELECT restaurant_name, cuisine, MAX(orders_placed) AS max_orders_5m, MAX(gross_sales) AS max_sales_5m
FROM restaurant_metrics_5m
WHERE window_end >= now() - INTERVAL '10 minutes'
GROUP BY restaurant_name, cuisine
ORDER BY max_sales_5m DESC
LIMIT 5;

-- 7. Consistency check: delivered orders in both tables
SELECT (SELECT COUNT(*) FROM orders WHERE status = 'DELIVERED') AS delivered_in_orders,
       (SELECT COUNT(*) FROM deliveries)                       AS rows_in_deliveries;

-- 8. Micro-batches written by each streaming query
SELECT query_name, COUNT(*) AS batches, SUM(rows_upserted) AS rows_upserted, MAX(processed_at) AS last_batch
FROM batch_log
GROUP BY query_name
ORDER BY query_name;

-- Example SQL Queries for Streaming Analytics Platform
-- These queries demonstrate how to query streaming data from Iceberg tables

-- 1. Query recent streaming aggregations (last 1 hour)
SELECT 
    user_id,
    SUM(transaction_count) as total_transactions,
    SUM(total_amount) as total_spent,
    AVG(avg_amount) as avg_transaction_amount,
    MAX(max_fraud_score) as highest_fraud_score,
    COUNT(*) as time_windows
FROM iceberg.analytics.user_transaction_aggregations
WHERE window_start >= NOW() - INTERVAL '1' HOUR
GROUP BY user_id
ORDER BY total_spent DESC
LIMIT 10;

-- 2. Real-time fraud detection query
SELECT 
    user_id,
    total_amount,
    avg_fraud_score,
    CASE 
        WHEN avg_fraud_score > 0.8 THEN 'HIGH_RISK'
        WHEN avg_fraud_score > 0.5 THEN 'MEDIUM_RISK'
        ELSE 'LOW_RISK'
    END as risk_level,
    window_start
FROM iceberg.analytics.user_transaction_aggregations
WHERE window_start >= NOW() - INTERVAL '30' MINUTE
    AND avg_fraud_score > 0.5
ORDER BY avg_fraud_score DESC;

-- 3. Merchant performance analysis
SELECT 
    merchant,
    COUNT(*) as transaction_count,
    SUM(amount) as total_revenue,
    AVG(amount) as avg_transaction_value
FROM (
    SELECT 
        unnest(merchants) as merchant,
        total_amount / transaction_count as amount
    FROM iceberg.analytics.user_transaction_aggregations
    WHERE window_start >= NOW() - INTERVAL '2' HOUR
) t
GROUP BY merchant
ORDER BY total_revenue DESC;

-- 4. Dashboard metrics
SELECT 
    'Total Transactions' as metric,
    SUM(transaction_count) as value
FROM iceberg.analytics.user_transaction_aggregations
WHERE window_start >= NOW() - INTERVAL '1' HOUR
UNION ALL
SELECT 
    'Total Volume' as metric,
    SUM(total_amount) as value
FROM iceberg.analytics.user_transaction_aggregations
WHERE window_start >= NOW() - INTERVAL '1' HOUR
UNION ALL
SELECT 
    'Active Users' as metric,
    COUNT(DISTINCT user_id) as value
FROM iceberg.analytics.user_transaction_aggregations
WHERE window_start >= NOW() - INTERVAL '1' HOUR;

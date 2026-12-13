SELECT
    ss_customer_sk,
    SUM(ss_sales_price) AS total_amount,
    COUNT(*) AS order_count
FROM sf1.store_sales
WHERE ss_customer_sk IS NOT NULL AND ss_sales_price > 100
GROUP BY ss_customer_sk
HAVING SUM(ss_sales_price) > 1000
ORDER BY total_amount DESC

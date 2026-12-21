-- Test F-1: Stratification Test

SELECT
    CASE
        WHEN net_sales_amt < 1000
            THEN 'Below 1K'

        WHEN net_sales_amt <= 3000
            THEN '1K - 3K'

        ELSE 'Above 3K'
    END AS revenue_band,

    COUNT(*) AS transaction_count,

    SUM(net_sales_amt) AS total_net_sales

FROM Fact_Rx_Sales

GROUP BY
    CASE
        WHEN net_sales_amt < 1000
            THEN 'Below 1K'

        WHEN net_sales_amt <= 3000
            THEN '1K - 3K'

        ELSE 'Above 3K'
    END

ORDER BY
    MIN(net_sales_amt);


-- Test F-2: Referential Integrity Test

SELECT
    f.rx_id,
    f.hcp_sk,
    f.product_sk

FROM Fact_Rx_Sales f

LEFT JOIN Dim_HCP h
    ON f.hcp_sk = h.hcp_sk

LEFT JOIN Dim_Product p
    ON f.product_sk = p.product_sk

WHERE
    h.hcp_sk IS NULL
    OR p.product_sk IS NULL;

-- Additional SCD2 attribution check

SELECT
    f.rx_id,
    f.rx_date,
    h.hcp_id,
    h.territory_code,
    h.tier,
    f.hcp_sk

FROM Fact_Rx_Sales f

JOIN Dim_HCP h
    ON f.hcp_sk = h.hcp_sk

WHERE f.rx_id IN (
    'RX-1001',
    'RX-1009'
)

ORDER BY f.rx_id;

-- Verify orphan 

SELECT
    f.rx_id,
    f.hcp_sk,
    h.hcp_id,
    h.territory_code

FROM Fact_Rx_Sales f

JOIN Dim_HCP h
    ON f.hcp_sk = h.hcp_sk

WHERE f.rx_id = 'RX-1011';


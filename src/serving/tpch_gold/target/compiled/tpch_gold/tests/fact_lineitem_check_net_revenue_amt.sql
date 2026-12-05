SELECT *
FROM "iceberg"."gold"."fact_lineitem"
WHERE
    net_revenue_amt IS NULL
    OR net_revenue_amt <> CAST(
        gross_revenue_amt * (1 - discount_rate)
        AS DECIMAL(32,4)
    )
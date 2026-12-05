SELECT * 
FROM "iceberg"."gold"."fact_lineitem"
WHERE
    discount_amt IS NULL
    OR discount_amt <> CAST(
        gross_revenue_amt * discount_rate
        AS DECIMAL(32,4)
    )
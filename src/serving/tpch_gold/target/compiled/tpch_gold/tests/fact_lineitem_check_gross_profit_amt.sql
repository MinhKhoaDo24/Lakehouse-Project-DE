SELECT *
FROM "iceberg"."gold"."fact_lineitem"
WHERE
    gross_profit_amt IS NULL
    OR gross_profit_amt <> CAST(
        net_revenue_amt - cogs_amt
        AS DECIMAL(32,4)
    )
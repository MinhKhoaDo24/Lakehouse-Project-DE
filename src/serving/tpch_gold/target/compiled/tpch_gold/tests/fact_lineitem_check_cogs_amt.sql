SELECT * 
FROM "iceberg"."gold"."fact_lineitem"
WHERE
    cogs_amt IS NULL
    OR cogs_amt <> CAST(
        unit_supply_cost * quantity
        AS DECIMAL(32,4)
    )
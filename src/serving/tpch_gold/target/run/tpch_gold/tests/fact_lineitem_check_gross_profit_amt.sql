
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  SELECT *
FROM "iceberg"."gold"."fact_lineitem"
WHERE
    gross_profit_amt IS NULL
    OR gross_profit_amt <> CAST(
        net_revenue_amt - cogs_amt
        AS DECIMAL(32,4)
    )
  
  
      
    ) dbt_internal_test
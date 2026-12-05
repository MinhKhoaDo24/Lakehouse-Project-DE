
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  SELECT * 
FROM "iceberg"."gold"."fact_lineitem"
WHERE
    discount_amt IS NULL
    OR discount_amt <> CAST(
        gross_revenue_amt * discount_rate
        AS DECIMAL(32,4)
    )
  
  
      
    ) dbt_internal_test
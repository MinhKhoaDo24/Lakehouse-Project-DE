
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  SELECT * FROM "iceberg"."gold"."fact_lineitem"
WHERE unit_supply_cost <= 0
  
  
      
    ) dbt_internal_test
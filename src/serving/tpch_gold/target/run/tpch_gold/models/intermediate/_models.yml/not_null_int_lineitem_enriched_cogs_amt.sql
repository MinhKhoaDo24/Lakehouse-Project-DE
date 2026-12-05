
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select cogs_amt
from "iceberg"."gold_work"."int_lineitem_enriched"
where cogs_amt is null



  
  
      
    ) dbt_internal_test
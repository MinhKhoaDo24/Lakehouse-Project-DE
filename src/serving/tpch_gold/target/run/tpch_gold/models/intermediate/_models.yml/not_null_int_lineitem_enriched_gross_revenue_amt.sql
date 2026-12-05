
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select gross_revenue_amt
from "iceberg"."gold_work"."int_lineitem_enriched"
where gross_revenue_amt is null



  
  
      
    ) dbt_internal_test
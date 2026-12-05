
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select part_name
from "iceberg"."gold"."dim_part"
where part_name is null



  
  
      
    ) dbt_internal_test
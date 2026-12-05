
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    cust_fact_key as unique_field,
    count(*) as n_records

from "iceberg"."gold"."dim_customer"
where cust_fact_key is not null
group by cust_fact_key
having count(*) > 1



  
  
      
    ) dbt_internal_test
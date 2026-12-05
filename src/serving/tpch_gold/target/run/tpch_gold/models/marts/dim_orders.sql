-- back compat for old kwarg name
  
  
        
            
            
        

        

        merge into "iceberg"."gold"."dim_orders" as DBT_INTERNAL_DEST
            using "iceberg"."gold"."dim_orders__dbt_tmp" as DBT_INTERNAL_SOURCE
            on (
                DBT_INTERNAL_SOURCE.order_key = DBT_INTERNAL_DEST.order_key
            )

        
        when matched then update set
            "order_fact_key" = DBT_INTERNAL_SOURCE."order_fact_key","order_key" = DBT_INTERNAL_SOURCE."order_key","order_status" = DBT_INTERNAL_SOURCE."order_status","order_priority" = DBT_INTERNAL_SOURCE."order_priority","ship_priority" = DBT_INTERNAL_SOURCE."ship_priority"
        

        when not matched then insert
            ("order_fact_key", "order_key", "order_status", "order_priority", "ship_priority")
        values
            (DBT_INTERNAL_SOURCE."order_fact_key", DBT_INTERNAL_SOURCE."order_key", DBT_INTERNAL_SOURCE."order_status", DBT_INTERNAL_SOURCE."order_priority", DBT_INTERNAL_SOURCE."ship_priority")

    

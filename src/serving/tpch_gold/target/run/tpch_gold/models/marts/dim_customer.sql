-- back compat for old kwarg name
  
  
        
            
            
        

        

        merge into "iceberg"."gold"."dim_customer" as DBT_INTERNAL_DEST
            using "iceberg"."gold"."dim_customer__dbt_tmp" as DBT_INTERNAL_SOURCE
            on (
                DBT_INTERNAL_SOURCE.cust_fact_key = DBT_INTERNAL_DEST.cust_fact_key
            )

        
        when matched then update set
            "cust_fact_key" = DBT_INTERNAL_SOURCE."cust_fact_key","cust_key" = DBT_INTERNAL_SOURCE."cust_key","cust_name" = DBT_INTERNAL_SOURCE."cust_name","address" = DBT_INTERNAL_SOURCE."address","phone" = DBT_INTERNAL_SOURCE."phone","act_balance" = DBT_INTERNAL_SOURCE."act_balance","mkt_segment" = DBT_INTERNAL_SOURCE."mkt_segment","nation_name" = DBT_INTERNAL_SOURCE."nation_name","region_name" = DBT_INTERNAL_SOURCE."region_name","valid_from" = DBT_INTERNAL_SOURCE."valid_from","valid_to" = DBT_INTERNAL_SOURCE."valid_to","is_current" = DBT_INTERNAL_SOURCE."is_current"
        

        when not matched then insert
            ("cust_fact_key", "cust_key", "cust_name", "address", "phone", "act_balance", "mkt_segment", "nation_name", "region_name", "valid_from", "valid_to", "is_current")
        values
            (DBT_INTERNAL_SOURCE."cust_fact_key", DBT_INTERNAL_SOURCE."cust_key", DBT_INTERNAL_SOURCE."cust_name", DBT_INTERNAL_SOURCE."address", DBT_INTERNAL_SOURCE."phone", DBT_INTERNAL_SOURCE."act_balance", DBT_INTERNAL_SOURCE."mkt_segment", DBT_INTERNAL_SOURCE."nation_name", DBT_INTERNAL_SOURCE."region_name", DBT_INTERNAL_SOURCE."valid_from", DBT_INTERNAL_SOURCE."valid_to", DBT_INTERNAL_SOURCE."is_current")

    

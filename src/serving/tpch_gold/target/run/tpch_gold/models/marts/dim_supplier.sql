-- back compat for old kwarg name
  
  
        
            
            
        

        

        merge into "iceberg"."gold"."dim_supplier" as DBT_INTERNAL_DEST
            using "iceberg"."gold"."dim_supplier__dbt_tmp" as DBT_INTERNAL_SOURCE
            on (
                DBT_INTERNAL_SOURCE.supp_fact_key = DBT_INTERNAL_DEST.supp_fact_key
            )

        
        when matched then update set
            "supp_fact_key" = DBT_INTERNAL_SOURCE."supp_fact_key","supp_key" = DBT_INTERNAL_SOURCE."supp_key","supp_name" = DBT_INTERNAL_SOURCE."supp_name","phone" = DBT_INTERNAL_SOURCE."phone","act_balance" = DBT_INTERNAL_SOURCE."act_balance","nation_name" = DBT_INTERNAL_SOURCE."nation_name","region_name" = DBT_INTERNAL_SOURCE."region_name","valid_from" = DBT_INTERNAL_SOURCE."valid_from","valid_to" = DBT_INTERNAL_SOURCE."valid_to","is_current" = DBT_INTERNAL_SOURCE."is_current"
        

        when not matched then insert
            ("supp_fact_key", "supp_key", "supp_name", "phone", "act_balance", "nation_name", "region_name", "valid_from", "valid_to", "is_current")
        values
            (DBT_INTERNAL_SOURCE."supp_fact_key", DBT_INTERNAL_SOURCE."supp_key", DBT_INTERNAL_SOURCE."supp_name", DBT_INTERNAL_SOURCE."phone", DBT_INTERNAL_SOURCE."act_balance", DBT_INTERNAL_SOURCE."nation_name", DBT_INTERNAL_SOURCE."region_name", DBT_INTERNAL_SOURCE."valid_from", DBT_INTERNAL_SOURCE."valid_to", DBT_INTERNAL_SOURCE."is_current")

    

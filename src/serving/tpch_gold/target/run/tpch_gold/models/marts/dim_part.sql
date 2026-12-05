-- back compat for old kwarg name
  
  
        
            
            
        

        

        merge into "iceberg"."gold"."dim_part" as DBT_INTERNAL_DEST
            using "iceberg"."gold"."dim_part__dbt_tmp" as DBT_INTERNAL_SOURCE
            on (
                DBT_INTERNAL_SOURCE.part_fact_key = DBT_INTERNAL_DEST.part_fact_key
            )

        
        when matched then update set
            "part_fact_key" = DBT_INTERNAL_SOURCE."part_fact_key","part_key" = DBT_INTERNAL_SOURCE."part_key","part_name" = DBT_INTERNAL_SOURCE."part_name","manufacturer" = DBT_INTERNAL_SOURCE."manufacturer","brand" = DBT_INTERNAL_SOURCE."brand","type" = DBT_INTERNAL_SOURCE."type","size" = DBT_INTERNAL_SOURCE."size","container" = DBT_INTERNAL_SOURCE."container","retail_price" = DBT_INTERNAL_SOURCE."retail_price","valid_from" = DBT_INTERNAL_SOURCE."valid_from","valid_to" = DBT_INTERNAL_SOURCE."valid_to","is_current" = DBT_INTERNAL_SOURCE."is_current"
        

        when not matched then insert
            ("part_fact_key", "part_key", "part_name", "manufacturer", "brand", "type", "size", "container", "retail_price", "valid_from", "valid_to", "is_current")
        values
            (DBT_INTERNAL_SOURCE."part_fact_key", DBT_INTERNAL_SOURCE."part_key", DBT_INTERNAL_SOURCE."part_name", DBT_INTERNAL_SOURCE."manufacturer", DBT_INTERNAL_SOURCE."brand", DBT_INTERNAL_SOURCE."type", DBT_INTERNAL_SOURCE."size", DBT_INTERNAL_SOURCE."container", DBT_INTERNAL_SOURCE."retail_price", DBT_INTERNAL_SOURCE."valid_from", DBT_INTERNAL_SOURCE."valid_to", DBT_INTERNAL_SOURCE."is_current")

    

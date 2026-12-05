
      merge into "iceberg"."gold_history"."snap_part" as DBT_INTERNAL_DEST
    using "iceberg"."gold_history"."snap_part__dbt_tmp" as DBT_INTERNAL_SOURCE
    on DBT_INTERNAL_SOURCE.dbt_scd_id = DBT_INTERNAL_DEST.dbt_scd_id

    when matched
     
       and DBT_INTERNAL_DEST.dbt_valid_to is null
     
     and DBT_INTERNAL_SOURCE.dbt_change_type in ('update', 'delete')
        then update
        set dbt_valid_to = DBT_INTERNAL_SOURCE.dbt_valid_to

    when not matched
     and DBT_INTERNAL_SOURCE.dbt_change_type = 'insert'
        then insert ("part_key", "part_name", "manufacturer", "brand", "type", "size", "container", "retail_price", "batch_updated_at", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to", "dbt_scd_id")
        values (DBT_INTERNAL_SOURCE."part_key", DBT_INTERNAL_SOURCE."part_name", DBT_INTERNAL_SOURCE."manufacturer", DBT_INTERNAL_SOURCE."brand", DBT_INTERNAL_SOURCE."type", DBT_INTERNAL_SOURCE."size", DBT_INTERNAL_SOURCE."container", DBT_INTERNAL_SOURCE."retail_price", DBT_INTERNAL_SOURCE."batch_updated_at", DBT_INTERNAL_SOURCE."dbt_updated_at", DBT_INTERNAL_SOURCE."dbt_valid_from", DBT_INTERNAL_SOURCE."dbt_valid_to", DBT_INTERNAL_SOURCE."dbt_scd_id")


  
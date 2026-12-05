
      merge into "iceberg"."gold_history"."snap_customer" as DBT_INTERNAL_DEST
    using "iceberg"."gold_history"."snap_customer__dbt_tmp" as DBT_INTERNAL_SOURCE
    on DBT_INTERNAL_SOURCE.dbt_scd_id = DBT_INTERNAL_DEST.dbt_scd_id

    when matched
     
       and DBT_INTERNAL_DEST.dbt_valid_to is null
     
     and DBT_INTERNAL_SOURCE.dbt_change_type in ('update', 'delete')
        then update
        set dbt_valid_to = DBT_INTERNAL_SOURCE.dbt_valid_to

    when not matched
     and DBT_INTERNAL_SOURCE.dbt_change_type = 'insert'
        then insert ("cust_key", "cust_name", "address", "phone", "act_balance", "mkt_segment", "nation_name", "region_name", "batch_updated_at", "dbt_updated_at", "dbt_valid_from", "dbt_valid_to", "dbt_scd_id")
        values (DBT_INTERNAL_SOURCE."cust_key", DBT_INTERNAL_SOURCE."cust_name", DBT_INTERNAL_SOURCE."address", DBT_INTERNAL_SOURCE."phone", DBT_INTERNAL_SOURCE."act_balance", DBT_INTERNAL_SOURCE."mkt_segment", DBT_INTERNAL_SOURCE."nation_name", DBT_INTERNAL_SOURCE."region_name", DBT_INTERNAL_SOURCE."batch_updated_at", DBT_INTERNAL_SOURCE."dbt_updated_at", DBT_INTERNAL_SOURCE."dbt_valid_from", DBT_INTERNAL_SOURCE."dbt_valid_to", DBT_INTERNAL_SOURCE."dbt_scd_id")


  
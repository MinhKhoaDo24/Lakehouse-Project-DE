
        
            delete from "iceberg"."gold"."fact_lineitem"
            where (
                order_date) in (
                select order_date
                from "iceberg"."gold"."fact_lineitem__dbt_tmp"
            )
                
                    and order_date = date '1995-01-01'
                ;

        
    

    insert into "iceberg"."gold"."fact_lineitem" ("line_item_key", "order_fact_key", "line_number", "cust_fact_key", "supp_fact_key", "part_fact_key", "order_date_key", "ship_date_key", "commit_date_key", "receipt_date_key", "quantity", "discount_rate", "tax_rate", "unit_supply_cost", "gross_revenue_amt", "discount_amt", "net_revenue_amt", "cogs_amt", "gross_profit_amt", "order_date")
    (
        select "line_item_key", "order_fact_key", "line_number", "cust_fact_key", "supp_fact_key", "part_fact_key", "order_date_key", "ship_date_key", "commit_date_key", "receipt_date_key", "quantity", "discount_rate", "tax_rate", "unit_supply_cost", "gross_revenue_amt", "discount_amt", "net_revenue_amt", "cogs_amt", "gross_profit_amt", "order_date"
        from "iceberg"."gold"."fact_lineitem__dbt_tmp"
    )
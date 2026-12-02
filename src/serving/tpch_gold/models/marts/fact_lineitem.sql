{{ config(
    unique_key='order_date',
    incremental_strategy='delete+insert',
    incremental_predicates=["order_date = date '" ~ var('batch_date') ~ "'"],
    properties={'format': "'PARQUET'", 'format_version': '2', 'compression_codec': "'ZSTD'", 'partitioning': "ARRAY['order_date']"},
    post_hook=["{% if var('expected_counts')['lineitem'] == 0 %}delete from {{ this }} where order_date = date '{{ var('batch_date') }}'{% else %}select 1{% endif %}"]
) }}

-- The candidate is a physical, prevalidated batch table in gold_work.
-- The Airflow DAG is the supported entry point for writes.
select
    line_item_key, order_fact_key, line_number, cust_fact_key, supp_fact_key, part_fact_key,
    order_date_key, ship_date_key, commit_date_key, receipt_date_key,
    quantity, discount_rate, tax_rate, unit_supply_cost, gross_revenue_amt,
    discount_amt, net_revenue_amt, cogs_amt, gross_profit_amt, order_date
from {{ ref('int_lineitem_enriched') }}
where order_date = date '{{ var("batch_date") }}'

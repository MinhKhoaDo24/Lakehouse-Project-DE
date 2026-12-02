{{ config(
            unique_key='cust_fact_key', 
            incremental_strategy='merge') }}

select
    cast(dbt_scd_id as varchar) as cust_fact_key,
    cust_key,
    cust_name,
    address,
    phone,
    act_balance,
    mkt_segment,
    nation_name,
    region_name,
    cast(dbt_valid_from as date) as valid_from,
    cast(dbt_valid_to as date) as valid_to,
    dbt_valid_to is null as is_current
from {{ ref('snap_customer') }}
{% if is_incremental() %}
#chỉ lấy những phiên bản Customer được tạo mới hoặc kết thúc hiệu lực trong ngày đang xử lý
where cast(dbt_valid_from as date) = date '{{ var("batch_date") }}'
   or cast(dbt_valid_to as date) = date '{{ var("batch_date") }}'
{% endif %}

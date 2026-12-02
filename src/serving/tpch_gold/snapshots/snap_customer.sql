{% snapshot snap_customer %}
{{ config(
    unique_key='cust_key',
    strategy='check',
    check_cols=['cust_name', 'address', 'phone', 'act_balance', 'mkt_segment', 'nation_name', 'region_name'],
    updated_at='batch_updated_at',
    hard_deletes='ignore'
) }}
select
    e.cust_key,
    e.cust_name, e.address, e.phone, e.act_balance, e.mkt_segment, n.nation_name, r.region_name,
    cast(e.ingest_date as timestamp(6)) as batch_updated_at
from {{ ref('stg_customer') }} e
left join {{ ref('stg_nation') }} n on e.nation_key = n.nation_key
left join {{ ref('stg_region') }} r on n.region_key = r.region_key
{% endsnapshot %}

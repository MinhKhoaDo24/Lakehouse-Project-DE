{% snapshot snap_supplier %}
{{ config(
    unique_key='supp_key',
    strategy='check',
    check_cols=['supp_name', 'phone', 'act_balance', 'nation_name', 'region_name'],
    updated_at='batch_updated_at',
    hard_deletes='ignore'
) }}
select
    e.supp_key,
    e.supp_name, e.phone, e.act_balance, n.nation_name, r.region_name,
    cast(e.ingest_date as timestamp(6)) as batch_updated_at
from {{ ref('stg_supplier') }} e
left join {{ ref('stg_nation') }} n on e.nation_key = n.nation_key
left join {{ ref('stg_region') }} r on n.region_key = r.region_key
{% endsnapshot %}

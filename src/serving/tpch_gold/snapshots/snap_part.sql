{% snapshot snap_part %}
{{ config(
    unique_key='part_key',
    strategy='check',
    check_cols=['part_name', 'manufacturer', 'brand', 'type', 'size', 'container', 'retail_price'],
    updated_at='batch_updated_at',
    hard_deletes='ignore'
) }}
select
    e.part_key,
    e.part_name, e.manufacturer, e.brand, e.type, e.size, e.container, e.retail_price,
    cast(e.ingest_date as timestamp(6)) as batch_updated_at
from {{ ref('stg_part') }} e
{% endsnapshot %}

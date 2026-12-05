
    
    

with child as (
    select receipt_date_key as from_field
    from "iceberg"."gold"."fact_lineitem"
    where receipt_date_key is not null
),

parent as (
    select date_key as to_field
    from "iceberg"."gold"."dim_date"
)

select
    from_field

from child
left join parent
    on child.from_field = parent.to_field

where parent.to_field is null



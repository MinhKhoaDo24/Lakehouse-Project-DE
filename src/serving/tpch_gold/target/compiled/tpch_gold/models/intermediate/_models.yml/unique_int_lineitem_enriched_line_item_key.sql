
    
    

select
    line_item_key as unique_field,
    count(*) as n_records

from "iceberg"."gold_work"."int_lineitem_enriched"
where line_item_key is not null
group by line_item_key
having count(*) > 1



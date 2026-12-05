
    
    



select order_fact_key
from "iceberg"."gold_work"."int_lineitem_enriched"
where order_fact_key is null



SELECT * FROM {{ ref('fact_lineitem') }}
WHERE unit_supply_cost <= 0
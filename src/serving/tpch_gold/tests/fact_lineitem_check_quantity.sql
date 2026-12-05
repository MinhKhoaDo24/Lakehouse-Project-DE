SELECT * FROM {{ ref('fact_lineitem') }}
WHERE quantity <= 0
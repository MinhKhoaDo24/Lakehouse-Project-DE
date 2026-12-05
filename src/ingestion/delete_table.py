from pyiceberg.catalog import load_catalog

catalog = load_catalog("polaris")

# catalog.purge_table("bronze.orders")
# catalog.purge_table("bronze.customer")
# catalog.purge_table("bronze.nation")
# catalog.purge_table("bronze.partsupp")
# catalog.purge_table("bronze.region")
# catalog.purge_table("bronze.lineitem")
# catalog.purge_table("bronze.part")
# catalog.purge_table("bronze.supplier")

# catalog.purge_table("silver.orders")
# catalog.purge_table("silver.customer")
# catalog.purge_table("silver.nation")
# catalog.purge_table("silver.partsupp")
# catalog.purge_table("silver.region")
# catalog.purge_table("silver.lineitem")
# catalog.purge_table("silver.part")
# catalog.purge_table("silver.supplier")

#catalog.purge_table("gold_history.snap_customer")
catalog.purge_table("gold.dim_customer")



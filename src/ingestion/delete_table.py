from pyiceberg.catalog import load_catalog

catalog = load_catalog("polaris")

catalog.purge_table("bronze.part")
#catalog.purge_table("bronze.supplier")
polaris --client-id root \
  --client-secret secret \
  --realm POLARIS \
  setup apply ./trino_user.yaml

polaris --client-id root --client-secret secret --realm POLARIS \
  privileges list \
  --catalog lakehouse \
  --catalog-role trino_writer_cr

polaris --client-id root \
  --client-secret secret \
  --realm POLARIS \
  principals reset trino_user \
  --new-client-id trino_user \
  --new-client-secret 'TrinoUser-NewSecret-2026!'

polaris --client-id root \
  --client-secret secret \
  --realm POLARIS \
  setup apply ./spark_user.yaml

polaris --client-id root --client-secret secret --realm POLARIS \
  privileges list \
  --catalog lakehouse \
  --catalog-role spark_writer_cr

polaris --client-id root \
  --client-secret secret \
  --realm POLARIS \
  principals reset spark_user \
  --new-client-id spark_user \
  --new-client-secret 'SparkUser-NewSecret-2026!'
Welcome to your new dbt project!

### Connect dbt to Trino

This project uses the `dbt-trino` adapter to query Iceberg through the Trino
coordinator. Install dbt and the adapter in your Python environment:

```bash
python -m pip install dbt-core dbt-trino
```

From the repository root, start the services dbt needs:

```bash
docker compose up -d minio1 minio2 nginx polaris trino-coordinator trino-worker-1 trino-worker-2
```

Copy the example profile into dbt's default profile directory:

```bash
mkdir -p ~/.dbt
cp test_data_quality/profiles.yml.example ~/.dbt/profiles.yml
```

The example assumes dbt runs on the host and Trino is exposed on
`localhost:8080` by Docker Compose. If dbt runs in a container on the Compose
network, use `trino-coordinator` for `host` instead. The profile's
`database: iceberg` is the Trino catalog (from
`infra/trino/config/catalog/iceberg.properties`); `schema: silver` is the
Iceberg schema to use for dbt models.

Check connectivity and configuration from this directory:

```bash
cd test_data_quality
dbt debug
```

### Run the starter models and tests

```bash
dbt run
dbt test
```

The starter model intentionally includes a null `id`, so its `not_null` test
is expected to fail. This confirms dbt is executing the tests; remove the null
row in `models/example/my_first_dbt_model.sql` to make that test pass.

To run tests without first building the models, run `dbt test` after a
successful `dbt run`, or use existing relations in the target schema.


### Resources:
- Learn more about dbt [in the docs](https://docs.getdbt.com/docs/introduction)
- Check out [Discourse](https://discourse.getdbt.com/) for commonly asked questions and answers
- Join the [chat](https://community.getdbt.com/) on Slack for live discussions and support
- Find [dbt events](https://events.getdbt.com) near you
- Check out [the blog](https://blog.getdbt.com/) for the latest news on dbt's development and best practices

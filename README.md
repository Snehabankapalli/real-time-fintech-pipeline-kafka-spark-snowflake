# Real-Time Fintech Data Platform

I built this card transaction pipeline to explore two questions. Where should an invalid payment event go, and what happens when the same transaction arrives twice?

![Pipeline walkthrough](demo.gif)

## Follow one transaction

1. [The producer](src/producer/transaction_producer.py) defines the event fields and Avro schema.
2. [Spark Structured Streaming](src/spark/streaming_job.py) separates valid and invalid events. The rejected stream has its own Kafka topic and checkpoint.
3. [The Snowflake writer](src/spark/snowflake_writer.py) drops duplicate transaction IDs within a batch, then appends the result. A retry across batches can still duplicate a payment.
4. [The dbt models](dbt/models) take the data from staging to reporting. A [settlement check](dbt/tests/assert_no_negative_settled_amounts.sql) looks for negative settled amounts.

## Run the local tests

From the repository root in a clean Python 3.11 environment:

~~~sh
python -m pip install pytest pytest-mock
python -m pytest tests -q
~~~

[The fixtures](tests/conftest.py) supply test doubles for Spark and Kafka when those packages are absent. The suite checks Python behavior including validation, tokenization and rejected event classification. It cannot establish end-to-end delivery, throughput or uptime.

## What I would verify before a cutover

I would replay a batch after the warehouse accepted it but before Spark saved its checkpoint. I would compare transaction IDs and amounts against the source and test a staged merge keyed by transaction ID. That adds warehouse work but could prevent the same payment appearing twice across retries.

[Architecture notes](docs/ARCHITECTURE.md) · [Failure scenarios](docs/FAILURE_SCENARIOS.md) · [Quality checks](docs/DATA_QUALITY.md) · [Cost assumptions](docs/COST_OPTIMIZATION.md)

The notes describe design options. Running the full pipeline requires Kafka, schema registry, Spark connectors, Snowflake credentials and a configured dbt profile.

## Related Portfolio Systems

- [Data Engineering Observability Platform](https://github.com/Snehabankapalli/data-engineering-observability-platform) — monitoring layer built for platforms like this
- [Modern Data Platform Migration](https://github.com/Snehabankapalli/modern-data-platform-migration) — batch migration patterns that complement this streaming system
- [Healthcare Data Lake](https://github.com/Snehabankapalli/hipaa-data-lake-aws) — regulated healthcare variant of this architecture
- [GenAI Data Engineering Portfolio](https://github.com/Snehabankapalli/genai-de-portfolio) — AI tooling for intelligent pipeline management

---

## Contributing

See [CONTRIBUTING.md](.github/CONTRIBUTING.md) for setup, workflow, and code style.

---

## License

MIT License — see [LICENSE](LICENSE) for details.

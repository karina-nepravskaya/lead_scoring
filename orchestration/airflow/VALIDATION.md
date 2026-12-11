# Validation record — 2026-12-11

Executed in an isolated Python 3.12 environment, installed using requirements.txt and the vendored Airflow constraints.

- Dependency installation and package build/install: passed.
- pip check: no broken requirements.
- 14 unittest checks: passed, including a real PyArrow Parquet round-trip with Decimal price and target exclusion.
- Actual Apache Airflow 3.2.2 DagBag import/validation: three DAGs parsed successfully.
- Actual `airflow dags test lead_scoring_demo 2026-12-10`: SUCCESS, all five tasks completed.
- Demo outputs: 3 inputs, 3 simulated predictions, 1 candidate export, 2 rejected records, manifests and _READY hashes.
- JSON/YAML syntax and Python compilation: passed.

The native DAG test used a temporary SQLite metadata database solely for isolated testing. Delivered Compose uses PostgreSQL. No claim is made that SQLite is the recommended deployment.

Not executed here:
- Docker image build / Docker Compose services: Docker is unavailable in this execution environment. A GitHub Actions workflow performs the build, PostgreSQL initialization, tests and fixture DAG check.
- Live SageMaker, S3, Glue, Salesforce integration: no paid jobs or external account operations were executed.
- Live Google export: not implemented; delivered code only produces internal candidate export datasets.
- Production maturity/PIT migration, distributed source cursor/outbox, training and monitoring DAGs: outside this integration package and not declared complete.

Salesforce field mapping, API version, secret ID, Glue job names and reviewed business logic remain required external configuration. Empty/default config fails before starting Glue jobs.

FROM apache/airflow:3.2.2-python3.12
USER airflow
COPY --chown=airflow:root requirements.txt constraints-3.12.txt /tmp/build/
RUN pip install --no-cache-dir -r /tmp/build/requirements.txt --constraint /tmp/build/constraints-3.12.txt && pip check
COPY --chown=airflow:root pyproject.toml /tmp/project/pyproject.toml
COPY --chown=airflow:root src /tmp/project/src
RUN pip install --no-cache-dir --no-deps --no-build-isolation /tmp/project
COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root config /opt/airflow/config
COPY --chown=airflow:root fixtures /opt/airflow/fixtures
COPY --chown=airflow:root tests /opt/airflow/project-tests
COPY --chown=airflow:root tools /opt/airflow/project-tools

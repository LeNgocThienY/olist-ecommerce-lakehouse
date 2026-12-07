# Airflow with Java and the lakehouse package, so BashOperator tasks can run Spark locally
FROM eclipse-temurin:17-jre AS jre

FROM apache/airflow:2.10.3-python3.11
USER root
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH \
    LAKEHOUSE_HOME=/opt/lakehouse
USER airflow

# Airflow pins its own pandas/pyarrow/pyyaml: install only what it does not already ship
RUN pip install --no-cache-dir pyspark==3.5.3 delta-spark==3.2.1 pymongo==4.10.1
COPY --chown=airflow:root pyproject.toml /opt/lakehouse/
COPY --chown=airflow:root src /opt/lakehouse/src
RUN pip install --no-cache-dir --no-deps -e /opt/lakehouse \
    && cd /opt/lakehouse && python -m lakehouse warmup

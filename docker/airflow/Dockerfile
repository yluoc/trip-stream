FROM apache/airflow:3.4.1-python3.12

# Tasks run spark-submit in client mode, so the scheduler is the Spark driver: it
# needs the same Java, Spark and catalog jars as the cluster (the spark context is
# the docker/spark image, see docker-compose.yml).
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:/opt/java/openjdk/bin:${PATH}

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt \
    --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt

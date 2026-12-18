# One image for the Spark streaming app and the Python Kafka producer.
# Official Apache Spark image (bitnami/spark is gone from Docker Hub). The Kafka connector
# jars are baked in, so spark-submit needs no --packages download.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
ARG MAVEN=https://repo1.maven.org/maven2
RUN cd /opt/spark/jars \
 && curl -fsSLO $MAVEN/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar \
 && curl -fsSLO $MAVEN/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
 && curl -fsSLO $MAVEN/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSLO $MAVEN/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

COPY requirements-docker.txt /tmp/requirements-docker.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements-docker.txt

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    KAFKA_BOOTSTRAP_SERVERS=kafka:19092 \
    SPARK_KAFKA_JARS_BAKED=1 \
    PATH=/opt/spark/bin:$PATH
WORKDIR /app

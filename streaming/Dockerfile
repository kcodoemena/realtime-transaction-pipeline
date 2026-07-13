FROM bitnami/spark:3.5

USER root

# Install Python dependencies
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY fraud_scoring_job.py /app/fraud_scoring_job.py

# Download Kafka connector JARs for Spark
RUN mkdir -p /opt/bitnami/spark/jars/extra && \
    curl -L -o /opt/bitnami/spark/jars/extra/spark-sql-kafka.jar \
      "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar" && \
    curl -L -o /opt/bitnami/spark/jars/extra/kafka-clients.jar \
      "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.6.1/kafka-clients-3.6.1.jar" && \
    curl -L -o /opt/bitnami/spark/jars/extra/spark-token-provider.jar \
      "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar" && \
    curl -L -o /opt/bitnami/spark/jars/extra/commons-pool2.jar \
      "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.0/commons-pool2-2.12.0.jar" && \
    curl -L -o /opt/bitnami/spark/jars/extra/postgresql.jar \
      "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.2/postgresql-42.7.2.jar"

USER 1001

WORKDIR /app

ENTRYPOINT ["spark-submit", \
  "--jars", "/opt/bitnami/spark/jars/extra/spark-sql-kafka.jar,/opt/bitnami/spark/jars/extra/kafka-clients.jar,/opt/bitnami/spark/jars/extra/spark-token-provider.jar,/opt/bitnami/spark/jars/extra/commons-pool2.jar,/opt/bitnami/spark/jars/extra/postgresql.jar", \
  "/app/fraud_scoring_job.py"]

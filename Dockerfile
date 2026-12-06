FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    SPARK_VERSION=3.5.1 \
    HUDI_VERSION=0.15.0 \
    SPARK_HOME=/opt/spark \
    SPARK_CONF_DIR=/opt/spark-conf \
    JAVA_HOME=/usr/lib/jvm/java-17 \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3
ENV PATH=${SPARK_HOME}/bin:${PATH}

# 1. Java 17 (compatible amd64 et arm64)
RUN apt-get update && apt-get install -y --no-install-recommends \
      ca-certificates curl bash tini openjdk-17-jre-headless procps \
 && ln -sfn /usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture) /usr/lib/jvm/java-17 \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

# 2. Bibliothèques Python : Spark, JupyterLab, MinIO (boto3), Kafka et analyse
RUN pip install --no-cache-dir \
      pyspark==${SPARK_VERSION} \
      jupyterlab pandas numpy matplotlib requests pyarrow \
      boto3 confluent-kafka

# 3. Lien symbolique vers l'installation PySpark
RUN ln -s "$(python3 -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')" ${SPARK_HOME}

# 4. Connecteurs Java pré-téléchargés dans /opt/spark/jars (Driver + Executors) :
#    - S3A (MinIO)   : hadoop-aws + aws-java-sdk-bundle
#    - Kafka         : spark-sql-kafka + dépendances
#    - Apache Hudi   : hudi-spark3.5-bundle (tables COW Silver/Gold)
RUN set -e; cd ${SPARK_HOME}/jars; M=https://repo1.maven.org/maven2; \
    for jar in \
      org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
      com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
      org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar \
      org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
      org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
      org/apache/hudi/hudi-spark3.5-bundle_2.12/${HUDI_VERSION}/hudi-spark3.5-bundle_2.12-${HUDI_VERSION}.jar \
    ; do curl -fsSL -O "$M/$jar"; done

# 5. Configuration Spark par défaut (MinIO, Apache Hudi, partitions)
COPY conf/spark-defaults.conf ${SPARK_CONF_DIR}/spark-defaults.conf

WORKDIR /opt/spark-notebooks

ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["bash"]
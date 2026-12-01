FROM eclipse-temurin:11-jre-jammy AS java11

FROM python:3.11-slim-bookworm

ARG HADOOP_VERSION=3.3.6
ARG SPARK_VERSION=3.5.5

ENV JAVA_HOME=/opt/java/openjdk \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    YARN_CONF_DIR=/opt/hadoop/etc/hadoop \
    SPARK_HOME=/opt/spark \
    SPARK_CONF_DIR=/opt/spark/conf \
    PYSPARK_PYTHON=/usr/local/bin/python3 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3 \
    PYTHONPATH=/repo \
    HDFS_NAMENODE_USER=root \
    HDFS_DATANODE_USER=root \
    YARN_RESOURCEMANAGER_USER=root \
    YARN_NODEMANAGER_USER=root

ENV PATH="${JAVA_HOME}/bin:${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}"

# Dependencias de sistema
RUN apt-get update && apt-get install -y --no-install-recommends \
    procps \
    curl \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# OpenJDK 11 (Temurin)
COPY --from=java11 /opt/java/openjdk /opt/java/openjdk

# Camada separada: Hadoop 3.3.6
RUN curl -fsSL "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" -o /tmp/hadoop.tgz \
    && mkdir -p "${HADOOP_HOME}" \
    && tar -xzf /tmp/hadoop.tgz -C "${HADOOP_HOME}" --strip-components=1 \
    && rm -rf /tmp/hadoop.tgz "${HADOOP_HOME}/share/doc"

# Camada separada: Spark 3.5.x (prebuilt para hadoop3)
RUN curl -fsSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" -o /tmp/spark.tgz \
    && mkdir -p "${SPARK_HOME}" \
    && tar -xzf /tmp/spark.tgz -C "${SPARK_HOME}" --strip-components=1 \
    && rm -rf /tmp/spark.tgz

# Camada separada: pacotes Python
COPY docker/requirements-cluster.txt /tmp/requirements-cluster.txt
RUN pip install --no-cache-dir -r /tmp/requirements-cluster.txt \
    && rm -f /tmp/requirements-cluster.txt

# Configuracoes do Hadoop e Spark (podem ser sobrescritas por bind mount se necessario)
COPY hdfs/conf/*.xml "${HADOOP_CONF_DIR}/"
COPY spark/conf/spark-defaults.conf "${SPARK_CONF_DIR}/spark-defaults.conf"

# Entrypoint (garante LF mesmo em build a partir do Windows)
COPY docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN sed -i 's/\r$//' /usr/local/bin/entrypoint.sh \
    && chmod +x /usr/local/bin/entrypoint.sh \
    && mkdir -p /hadoop/dfs/name /hadoop/dfs/data /hadoop/tmp /metastore /repo

WORKDIR /repo

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]

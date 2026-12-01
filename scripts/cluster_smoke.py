"""Smoke test do cluster Hadoop/YARN/Spark.

Cria uma SparkSession em YARN, grava e le 1 milhao de linhas em hdfs:///tmp/smoke,
executa `SHOW DATABASES` (validando o metastore Hive/Derby) e imprime applicationId,
contagem, numero de executores ativos e fator de replicacao dos arquivos no HDFS.
"""
from __future__ import annotations

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SMOKE_PATH = "hdfs://namenode:9000/tmp/smoke"
EXPECTED_ROWS = 1_000_000


def get_active_executors(spark: SparkSession) -> int:
    """Conta executores ativos conectados ao SparkContext (excluindo o driver)."""
    jmap = spark.sparkContext._jsc.sc().getExecutorMemoryStatus()
    # getExecutorMemoryStatus inclui o driver + cada executor YARN ativo.
    return max(0, int(jmap.size()) - 1)


def get_hdfs_replication(spark: SparkSession, path: str) -> set[int]:
    """Retorna os fatores de replicacao dos arquivos Parquet gravados no caminho HDFS."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    fs_path = jvm.org.apache.hadoop.fs.Path(path)
    fs = fs_path.getFileSystem(conf)
    replications: set[int] = set()
    for status in fs.listStatus(fs_path):
        name = status.getPath().getName()
        if status.isFile() and name.endswith(".parquet"):
            replications.add(int(status.getReplication()))
    return replications


def main() -> int:
    spark = (
        SparkSession.builder
        .appName("cluster-smoke")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        app_id = spark.sparkContext.applicationId

        df_write = (
            spark.range(0, EXPECTED_ROWS, numPartitions=8)
            .withColumn("grupo", (F.col("id") % 100).cast("int"))
        )
        df_write.write.mode("overwrite").parquet(SMOKE_PATH)

        df_read = spark.read.parquet(SMOKE_PATH)
        row_count = df_read.count()

        databases = [row[0] for row in spark.sql("SHOW DATABASES").collect()]
        active_executors = get_active_executors(spark)
        replications = get_hdfs_replication(spark, SMOKE_PATH)
        rep_value = next(iter(replications)) if len(replications) == 1 else sorted(replications)

        print(f"applicationId: {app_id}")
        print(f"contagem: {row_count}")
        print(f"executores_ativos: {active_executors}")
        print(f"replicacao_hdfs: {rep_value}")
        print(f"databases: {databases}")

        if row_count != EXPECTED_ROWS:
            print(f"ERRO: contagem esperada {EXPECTED_ROWS}, obtida {row_count}", file=sys.stderr)
            return 1
        if active_executors < 2:
            print(f"ERRO: esperados >= 2 executores ativos, obtidos {active_executors}", file=sys.stderr)
            return 1
        if replications != {2}:
            print(f"ERRO: replicacao esperada 2, obtida {sorted(replications)}", file=sys.stderr)
            return 1
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())

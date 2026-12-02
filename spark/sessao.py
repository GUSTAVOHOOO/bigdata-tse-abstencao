"""Fábrica de SparkSession para execução no cluster YARN ou em testes locais."""
from __future__ import annotations

from pyspark.sql import SparkSession


def criar_sessao(
    nome: str,
    master: str = "yarn",
    executores: int | None = None,
    conf: dict | None = None,
) -> SparkSession:
    """Cria ou reutiliza uma SparkSession configurada para o modo informado.

    Em modo `local*`, desativa o catálogo Hive (Derby embarcado aceita apenas uma
    JVM por vez), o event log no HDFS e a UI web para manter os testes isolados.
    Em modo `yarn`, mantém o suporte ao catálogo Hive configurado em
    `spark-defaults.conf`.
    """
    builder = SparkSession.builder.appName(nome).master(master)

    if master.startswith("local"):
        builder = (
            builder.config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.eventLog.enabled", "false")
            .config("spark.ui.enabled", "false")
        )
    else:
        if executores is not None:
            builder = builder.config("spark.executor.instances", str(executores))
        builder = builder.enableHiveSupport()

    for chave, valor in (conf or {}).items():
        builder = builder.config(chave, str(valor))

    return builder.getOrCreate()

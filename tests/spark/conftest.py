"""Configuração dos testes PySpark (SparkSession local sem Hive/Derby).

Quando `pyspark` não está instalado (ex.: venv do host Windows), todo o diretório
`tests/spark` é pulado para manter a suíte do host verde.
"""
from __future__ import annotations

import importlib.util

import pytest

if importlib.util.find_spec("pyspark") is None:
    pytest.skip("pyspark não instalado neste ambiente", allow_module_level=True)


@pytest.fixture(scope="session")
def spark():
    """SparkSession local[2] com catálogo em memória (sem Derby/Hive)."""
    from spark.sessao import criar_sessao

    sessao = criar_sessao(
        nome="testes-silver-pyspark",
        master="local[2]",
        conf={
            "spark.hadoop.fs.defaultFS": "file:///",
            "spark.sql.shuffle.partitions": "4",
        },
    )
    try:
        yield sessao
    finally:
        sessao.stop()

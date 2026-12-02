"""A carga de referência em Spark dá o mesmo resultado que a de pandas (roda no contêiner)."""
from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from benchmarks import cargas

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures"


@pytest.mark.parametrize("arquivo", ["amostra_tse.csv", "amostra_tse_2014.csv"])
def test_carga_spark_igual_a_pandas(spark, arquivo, tmp_path):
    entrada = FIXTURES / arquivo
    esperado_p = tmp_path / "pandas.parquet"
    cargas.carga_pandas([entrada], esperado_p)
    saida = tmp_path / "spark"
    n = cargas.carga_spark(spark, [f"file://{entrada.as_posix()}"], saida.as_posix())
    a = pd.read_parquet(esperado_p)
    b = pd.read_parquet(saida)
    assert n == len(b) == len(a)
    chaves = ["ano", "sg_uf", "faixa_etaria"]
    pd.testing.assert_frame_equal(
        a.sort_values(chaves).reset_index(drop=True),
        b[cargas.COLUNAS_SAIDA].sort_values(chaves).reset_index(drop=True),
        check_dtype=False,
    )

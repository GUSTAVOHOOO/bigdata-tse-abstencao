"""Testes TDD do recorte estratificado (amostra determinística da fato), em PySpark local.

A fato sintética tem o mesmo esquema da `dw.fato_comparecimento`. Os estratos são eleição × turno ×
UF: o par (`sk_tempo`) já é eleição e turno, e a UF vem de um mapa `sk_local` → UF montado no teste.
"""
from __future__ import annotations

import pandas as pd
import pytest

N_LINHAS = 20_000
TEMPOS = [1, 2, 3, 4]  # 2 eleições × 2 turnos
UF_DE_LOCAL = {1: "AC", 2: "AC", 3: "SP", 4: "SP", 5: "SP", 6: "BA"}

ESQUEMA = (
    "sk_tempo int, sk_local int, sk_faixa_etaria int, sk_escolaridade int, sk_perfil int, "
    "nr_zona smallint, qt_aptos int, qt_comparecimento int, qt_abstencao int, "
    "qt_comparec_facultativo int, qt_abst_facultativo int, voto_facultativo boolean, "
    "tem_2o_turno boolean, inconsistente boolean, perfil_implausivel boolean, ano smallint"
)


def _linhas() -> list[tuple]:
    """20.000 células de grão único (a combinação das seis chaves não se repete)."""
    locais = sorted(UF_DE_LOCAL)
    saida = []
    for i in range(N_LINHAS):
        tempo = TEMPOS[i % len(TEMPOS)]
        local = locais[(i // len(TEMPOS)) % len(locais)]
        zona = 1 + (i // (len(TEMPOS) * len(locais))) % 50
        faixa = 1 + (i // 7) % 11
        escol = 1 + (i // 3) % 8
        perfil = 1 + (i // 5) % 10
        aptos = 10 + i % 90
        saida.append(
            (tempo, local, faixa, escol, perfil, zona, aptos, aptos - 3, 3, 0, 0, None, False, False, False,
             2012 if tempo <= 2 else 2014)
        )
    return saida


@pytest.fixture(scope="module")
def fato(spark):
    df = spark.createDataFrame(_linhas(), ESQUEMA)
    df.cache().count()
    return df


def _conjunto(df) -> set[tuple]:
    return {tuple(r) for r in df.collect()}


def test_recorte_deterministico(spark, fato):
    from warehouse.recorte import selecionar

    a = selecionar(fato, 0.05)
    b = selecionar(fato, 0.05)
    assert a.columns == fato.columns, "o recorte mantém as colunas da fato, inclusive `ano`"
    conjunto_a = _conjunto(a)
    assert conjunto_a == _conjunto(b)
    assert 0 < len(conjunto_a) < N_LINHAS
    # A seleção depende só da chave da linha: ordem e particionamento da entrada não mudam o resultado
    embaralhada = fato.repartition(7).orderBy("qt_aptos", "sk_perfil", "nr_zona")
    assert _conjunto(selecionar(embaralhada, 0.05)) == conjunto_a
    # A semente muda o conjunto; a fração maior inclui a menor (mesmo limiar sobre o mesmo hash)
    assert _conjunto(selecionar(fato, 0.05, semente=7)) != conjunto_a
    assert _conjunto(selecionar(fato, 0.02)) <= conjunto_a
    assert selecionar(fato, 1.0).count() == N_LINHAS


def test_recorte_chave_com_zona_nula(spark, fato):
    """Zona nula não derruba nem muda o hash entre execuções."""
    from warehouse.recorte import selecionar

    nulas = fato.withColumn("nr_zona", fato["nr_zona"].cast("smallint")).where("sk_perfil = 1")
    sem_zona = nulas.selectExpr(*[("CAST(NULL AS smallint) AS nr_zona" if c == "nr_zona" else c) for c in nulas.columns])
    assert _conjunto(selecionar(sem_zona, 0.3)) == _conjunto(selecionar(sem_zona, 0.3))


def test_recorte_cobre_estratos(spark, fato):
    from warehouse.recorte import selecionar

    mapa = spark.createDataFrame(pd.DataFrame({"sk_local": list(UF_DE_LOCAL), "uf": list(UF_DE_LOCAL.values())}))

    def contagem(df):
        return (
            df.join(mapa, "sk_local")
            .groupBy("sk_tempo", "uf")
            .count()
            .toPandas()
            .set_index(["sk_tempo", "uf"])["count"]
        )

    total = contagem(fato)
    amostra = contagem(selecionar(fato, 0.05)).reindex(total.index).fillna(0)
    grandes = total[total >= 2_000]
    assert len(grandes) >= 4, "a fixture precisa de estratos grandes"
    for estrato, n in grandes.items():
        fracao = amostra[estrato] / n
        assert 0.03 <= fracao <= 0.07, f"estrato {estrato}: fração {fracao:.4f}"

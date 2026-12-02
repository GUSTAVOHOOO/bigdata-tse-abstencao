"""Testes de `benchmarks.validar_consultas.comparar` (sem rede, sem Spark)."""
import numpy as np
import pandas as pd

from benchmarks.validar_consultas import comparar


def _base() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "ano": [2020, 2020, 2022],
            "uf": ["SP", "MG", "SP"],
            "qt": [10, 20, 30],
            "taxa": [0.123456, 0.2, 0.3],
        }
    )


def test_ignora_a_ordem_das_linhas():
    a = _base()
    b = a.iloc[::-1].reset_index(drop=True)
    assert comparar(a, b, ["ano", "uf"]) == []


def test_tolera_1e_9_em_floats():
    a = _base()
    b = a.copy()
    b["taxa"] = b["taxa"] + 5e-10
    assert comparar(a, b, ["ano", "uf"]) == []


def test_acusa_linha_faltante():
    a = _base()
    b = a.iloc[:-1]
    problemas = comparar(a, b, ["ano", "uf"])
    assert problemas, "uma linha faltante precisa aparecer como divergência"
    assert any("falta" in p.lower() or "faltante" in p.lower() for p in problemas)


def test_acusa_diferenca_de_1e_6():
    a = _base()
    b = a.copy()
    b.loc[0, "taxa"] += 1e-6
    problemas = comparar(a, b, ["ano", "uf"])
    assert problemas
    assert any("taxa" in p for p in problemas)


def test_nulos_dos_dois_lados_sao_iguais_e_tipos_sao_normalizados():
    a = pd.DataFrame({"k": [1, 2], "v": pd.array([2014, None], dtype="Int64"), "x": [0.5, np.nan]})
    b = pd.DataFrame({"k": [2, 1], "v": [np.nan, 2014.0], "x": [np.nan, 0.5]})
    assert comparar(a, b, ["k"]) == []


def test_acusa_colunas_diferentes_e_linha_extra():
    a = _base()
    b = a.assign(extra=1)
    assert any("coluna" in p.lower() for p in comparar(a, b, ["ano", "uf"]))
    c = pd.concat([a, pd.DataFrame({"ano": [2024], "uf": ["RJ"], "qt": [1], "taxa": [0.1]})], ignore_index=True)
    assert any("extra" in p.lower() for p in comparar(a, c, ["ano", "uf"]))


def test_normaliza_decimal_decimal128_datas_e_categorias():
    from datetime import date
    from decimal import Decimal

    from bson.decimal128 import Decimal128

    a = pd.DataFrame(
        {
            "k": pd.Categorical(["x", "y"]),
            "d": [Decimal("0.123456"), Decimal("1.000000")],
            "m": [Decimal128("0.123456"), Decimal128("1")],
            "dia": [date(2024, 10, 6), date(2024, 10, 27)],
        }
    )
    b = pd.DataFrame(
        {
            "k": ["y", "x"],
            "d": [1.0, 0.123456],
            "m": [1, 0.123456],
            "dia": pd.to_datetime(["2024-10-27", "2024-10-06"]),
        }
    )
    assert comparar(a, b, ["k"]) == []


def test_inteiro_com_diferenca_de_um_e_acusado():
    a = pd.DataFrame({"k": [1, 2], "n": [10, 20]})
    b = pd.DataFrame({"k": [1, 2], "n": [10, 21]})
    assert any("'n'" in p for p in comparar(a, b, ["k"]))


# --- fix 1: `comparar` não pode depender do índice dos DataFrames ---------------------------------
def test_indice_invertido_sem_reset_index_e_igual():
    a = _base()
    b = a.iloc[::-1]  # o índice fica 2, 1, 0
    assert comparar(a, b, ["ano", "uf"]) == []


def test_linha_unica_com_indices_diferentes_acusa_a_diferenca():
    a = pd.DataFrame({"k": [1], "v": [0.5]}, index=[5])
    b = pd.DataFrame({"k": [1], "v": [0.7]}, index=[7])
    problemas = comparar(a, b, ["k"])
    assert problemas and any("'v'" in p for p in problemas)


def test_frame_filtrado_acusa_o_valor_e_nao_chave_repetida():
    big = pd.DataFrame({"k": [1, 2, 3, 4, 5], "v": [0.1, 0.2, 0.3, 0.4, 0.5]})
    a = big[big.k > 2]  # índice 2, 3, 4
    b = a.copy()
    b.loc[3, "v"] = 0.9
    problemas = comparar(a, b, ["k"])
    assert any("'v'" in p for p in problemas)
    assert not any("repetida" in p for p in problemas)
    assert comparar(a, a.copy(), ["k"]) == []


# --- Minor 2: guardas que faltavam ------------------------------------------------------------------
def test_chave_repetida_e_acusada():
    a = pd.DataFrame({"k": [1, 1, 2], "v": [1, 2, 3]})
    problemas = comparar(a, a.copy(), ["k"])
    assert any("repetida" in p for p in problemas)


def test_nulo_contra_valor_e_diferenca():
    a = pd.DataFrame({"k": [1, 2], "v": [0.5, np.nan]})
    b = pd.DataFrame({"k": [1, 2], "v": [0.5, 0.0]})
    assert any("'v'" in p for p in comparar(a, b, ["k"]))
    c = pd.DataFrame({"k": [1, 2], "n": pd.array([3, None], dtype="Int64")})
    d = pd.DataFrame({"k": [1, 2], "n": pd.array([3, 0], dtype="Int64")})
    assert any("'n'" in p for p in comparar(c, d, ["k"]))


def test_chaves_nulas_se_alinham():
    a = pd.DataFrame({"k": pd.array([1, None], dtype="Int64"), "v": [10, 20]})
    b = pd.DataFrame({"k": [np.nan, 1.0], "v": [20, 10]})
    assert comparar(a, b, ["k"]) == []
    b2 = b.assign(v=[21, 10])
    assert any("'v'" in p for p in comparar(a, b2, ["k"]))

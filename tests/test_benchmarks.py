"""Testes do arcabouço de benchmarks (registro, medição e carga de referência)."""
from __future__ import annotations

import time
from pathlib import Path

import pandas as pd
import pytest

from benchmarks import cargas, medicao, registro

FIXTURES = Path(__file__).parent / "fixtures"


def _dorme() -> int:
    time.sleep(3)
    return 1


def _devolve_linhas() -> int:
    return 42


def _aloca_demais() -> int:
    bloco = bytearray(400 * 1024 * 1024)
    for i in range(0, len(bloco), 4096):  # toca as páginas para o sistema contá-las
        bloco[i] = 1
    time.sleep(2)
    return len(bloco)


def _morre_sem_avisar() -> int:
    import os

    os._exit(3)  # sai sem enviar resposta e sem estourar memória


def _linha(**extra) -> dict:
    base = {
        "experimento": "E0",
        "tecnologia": "pandas",
        "repeticao": 1,
        "tempo_s": 1.5,
        "fria": True,
        "hardware": "teste",
    }
    base.update(extra)
    return base


def test_registrar_valida_colunas(tmp_path):
    destino = tmp_path / "resultados.csv"
    with pytest.raises(ValueError, match="coluna_inventada"):
        registro.registrar(_linha(coluna_inventada=1), destino)
    with pytest.raises(ValueError, match="tecnologia"):
        registro.registrar({k: v for k, v in _linha().items() if k != "tecnologia"}, destino)
    assert not destino.exists()  # nada gravado quando a validação falha

    registro.registrar(_linha(consulta="C1"), destino)
    registro.registrar(_linha(repeticao=2, tempo_s="falha_timeout"), destino)
    df = pd.read_csv(destino, dtype=str, keep_default_na=False)
    assert list(df.columns) == registro.COLUNAS
    assert len(df) == 2
    assert df.loc[1, "tempo_s"] == "falha_timeout"
    assert df.loc[0, "consulta"] == "C1"
    assert df.loc[0, "memoria_mb"] == ""  # coluna não informada fica vazia


def test_registrar_nao_aceita_arquivo_com_cabecalho_diferente(tmp_path):
    destino = tmp_path / "resultados.csv"
    destino.write_text("a,b\n1,2\n", encoding="utf-8")
    with pytest.raises(ValueError, match="cabeçalho"):
        registro.registrar(_linha(), destino)


def test_medir_timeout_vira_falha():
    m = medicao.medir(_dorme, timeout_s=1)
    assert m.tempo_s == "falha_timeout"


def test_medir_devolve_tempo_e_linhas():
    m = medicao.medir(_devolve_linhas, timeout_s=60)
    assert isinstance(m.tempo_s, float) and m.tempo_s >= 0
    assert m.linhas == 42
    assert m.memoria_mb and m.memoria_mb > 0


def test_medir_estouro_de_memoria_vira_falha():
    m = medicao.medir(_aloca_demais, timeout_s=60, limite_mem_mb=250)
    assert m.tempo_s == "falha_memoria"


def test_lista_de_arquivos_e_fixa_e_aninhada(tmp_path):
    for i in range(10):
        (tmp_path / f"a{i}.csv").write_text("x" * (100 * (i + 1)), encoding="utf-8")
    a = cargas.arquivos_da_fracao(0.25, tmp_path)
    b = cargas.arquivos_da_fracao(0.25, tmp_path)
    maior = cargas.arquivos_da_fracao(0.5, tmp_path)
    tudo = cargas.arquivos_da_fracao(1.0, tmp_path)
    assert a == b  # mesma semente, mesma lista
    assert set(a) < set(maior) < set(tudo)  # as frações são aninhadas
    assert len(tudo) == 10
    # a fração é de bytes, não de arquivos
    total = sum(p.stat().st_size for p in tudo)
    assert sum(p.stat().st_size for p in a) >= 0.25 * total


@pytest.mark.parametrize("arquivo", ["amostra_tse.csv", "amostra_tse_2014.csv"])
def test_cargas_equivalentes(arquivo, tmp_path):
    entrada = [FIXTURES / arquivo]
    p = tmp_path / "pandas.parquet"
    d = tmp_path / "duckdb.parquet"
    n_p = cargas.carga_pandas(entrada, p)
    n_d = cargas.carga_duckdb(entrada, d)
    a = pd.read_parquet(p)
    b = pd.read_parquet(d)
    assert n_p == len(a) and n_d == len(b) and n_p > 0
    assert list(a.columns) == cargas.COLUNAS_SAIDA == list(b.columns)
    chaves = ["ano", "sg_uf", "faixa_etaria"]
    pd.testing.assert_frame_equal(
        a.sort_values(chaves).reset_index(drop=True),
        b.sort_values(chaves).reset_index(drop=True),
        check_dtype=False,
    )
    # só o 1º turno entra, e o total confere com a soma direta do CSV
    bruto = pd.read_csv(entrada[0], sep=";", encoding="latin-1", dtype=str)
    t1 = bruto[bruto["NR_TURNO"] == "1"]
    assert a["qt_aptos"].sum() == t1["QT_APTOS"].astype("int64").sum()
    assert a["qt_abstencao"].sum() == t1["QT_ABSTENCAO"].astype("int64").sum()


def test_morte_sem_resposta_so_e_falha_de_memoria_se_for_oom():
    assert medicao.morte_por_memoria(-9, 100, None)  # SIGKILL (OOM killer)
    assert medicao.morte_por_memoria(0xC0000017, 100, None)  # STATUS_NO_MEMORY do Windows
    assert medicao.morte_por_memoria(1, 950, 1000)  # RSS já a 90% do teto
    assert not medicao.morte_por_memoria(3, 100, 1000)  # saída qualquer com pouca memória
    assert not medicao.morte_por_memoria(3, 100, None)


def test_medir_filho_que_morre_sem_avisar_nao_vira_falha_de_memoria():
    with pytest.raises(RuntimeError, match="morreu sem resposta"):
        medicao.medir(_morre_sem_avisar, timeout_s=60, limite_mem_mb=4096)


def test_medir_na_thread_devolve_tempo_e_linhas():
    m = medicao.medir(_devolve_linhas, timeout_s=60, isolado=False)
    assert isinstance(m.tempo_s, float) and m.linhas == 42

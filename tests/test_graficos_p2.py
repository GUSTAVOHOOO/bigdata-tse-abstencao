"""Testes das figuras da Parte 2 (src/graficos_p2.py): dados sintéticos, sem rede, saída em tmp_path."""
import json

import numpy as np
import pandas as pd
import pytest

import src.graficos_p2 as g2

ANOS = [2012, 2014, 2016, 2018, 2020, 2022, 2024]
UFS = ["AC", "BA", "SP"]


# --------------------------------------------------------------------------------------------
# Dados sintéticos mínimos, com as colunas da Gold
# --------------------------------------------------------------------------------------------

def _tipo(ano: int) -> str:
    return "municipal" if ano % 4 == 0 else "geral"


@pytest.fixture
def c01() -> pd.DataFrame:
    linhas = []
    for i, ano in enumerate(ANOS):
        for turno in (1, 2):
            aptos = 1_000_000 + 10_000 * i
            abst = int(aptos * (0.16 + 0.01 * i + 0.02 * (turno - 1)))
            linhas.append((ano, turno, _tipo(ano), aptos, abst, abst / aptos))
    return pd.DataFrame(linhas, columns=["ano", "nr_turno", "tipo_eleicao", "qt_aptos", "qt_abstencao", "taxa_abstencao"])


@pytest.fixture
def uf() -> pd.DataFrame:
    linhas = []
    for i, ano in enumerate(ANOS):
        for j, sg in enumerate(UFS + ["ZZ"]):
            aptos = 100_000 * (j + 1)
            abst = int(aptos * (0.12 + 0.01 * i + 0.015 * ((i + j) % 3)))
            linhas.append((ano, 1, _tipo(ano), sg, "Exterior" if sg == "ZZ" else "Sudeste", sg == "ZZ", aptos,
                           aptos - abst, abst, abst / aptos))
    return pd.DataFrame(linhas, columns=["ano", "nr_turno", "tipo_eleicao", "sg_uf", "nm_regiao", "exterior", "qt_aptos",
                                         "qt_comparecimento", "qt_abstencao", "taxa_abstencao"])


@pytest.fixture
def geojson(tmp_path):
    feats = []
    for k, sg in enumerate(UFS):
        x = float(k)
        anel = [[x, 0.0], [x + 0.9, 0.0], [x + 0.9, 0.9], [x, 0.9], [x, 0.0]]
        feats.append({"type": "Feature", "properties": {"sg_uf": sg}, "geometry": {"type": "Polygon", "coordinates": [anel]}})
    caminho = tmp_path / "ufs.geojson"
    caminho.write_text(json.dumps({"type": "FeatureCollection", "features": feats}), encoding="utf-8")
    return caminho


@pytest.fixture
def c03() -> pd.DataFrame:
    faixas = ["16–17", "18–24", "25–34", "35–44", "45–59", "60–69", "70+", "NÃO INFORMADO"]
    linhas = [(ano, 1, f, 1000 * (k + 1), 100 * (k + 1) + 20 * i, (100 * (k + 1) + 20 * i) / (1000 * (k + 1)))
              for i, ano in enumerate(ANOS) for k, f in enumerate(faixas)]
    return pd.DataFrame(linhas, columns=["ano", "nr_turno", "faixa_etaria_agrupada", "qt_aptos", "qt_abstencao", "taxa_abstencao"])


@pytest.fixture
def c04() -> pd.DataFrame:
    graus = ["ANALFABETO", "LÊ E ESCREVE", "ENSINO FUNDAMENTAL INCOMPLETO", "ENSINO FUNDAMENTAL COMPLETO",
             "ENSINO MÉDIO INCOMPLETO", "ENSINO MÉDIO COMPLETO", "SUPERIOR INCOMPLETO", "SUPERIOR COMPLETO", "NÃO INFORMADO"]
    linhas = [(ano, 1, k + 1, g, 5000, 1500 - 100 * k + 40 * i, (1500 - 100 * k + 40 * i) / 5000)
              for i, ano in enumerate(ANOS) for k, g in enumerate(graus)]
    return pd.DataFrame(linhas, columns=["ano", "nr_turno", "cd_grau_escolaridade", "ds_grau_escolaridade", "qt_aptos",
                                         "qt_abstencao", "taxa_abstencao"])


@pytest.fixture
def mun() -> pd.DataFrame:
    rng = np.random.default_rng(7)
    linhas = []
    for ano in (2012, 2024):
        for i in range(120):
            aptos = int(rng.integers(2_000, 200_000))
            abst = int(aptos * rng.uniform(0.08, 0.35))
            linhas.append((ano, 1, _tipo(ano), "SP", f"{i:05d}", f"M{i}", "Sudeste", False, float(aptos * 1.3),
                           float(rng.uniform(8_000, 80_000)), aptos, aptos - abst, abst, abst / aptos))
    linhas.append((2024, 1, "municipal", "ZZ", "99999", "EXTERIOR", "Exterior", True, np.nan, np.nan, 500, 400, 100, 0.2))
    return pd.DataFrame(linhas, columns=["ano", "nr_turno", "tipo_eleicao", "sg_uf", "cd_municipio_tse", "nm_municipio",
                                         "nm_regiao", "exterior", "populacao", "pib_per_capita", "qt_aptos",
                                         "qt_comparecimento", "qt_abstencao", "taxa_abstencao"])


@pytest.fixture
def res() -> pd.DataFrame:
    """Resultados de benchmark sintéticos: cada configuração tem 1 fria (lenta) e 5 quentes; pandas falha em 100%."""
    linhas = []

    def add(exp, tec, fmt, fracao, exec_, consulta, base, tam=None, srv=None, lat=None, falha=None):
        for rep in range(6):
            tempo = falha if falha else (base * 3 if rep == 0 else base * (1 + 0.01 * rep))
            linhas.append(dict(experimento=exp, tecnologia=tec, formato=fmt, fracao_dados=str(fracao), executores=exec_,
                               repeticao=rep, tempo_s=str(tempo), consulta=consulta, memoria_mb=500.0, tamanho_mb=tam,
                               latencia_rede_ms=lat, tempo_servidor_ms=srv, fria=rep == 0, observacao=""))

    for tec, k in [("pandas", 10), ("duckdb", 3), ("spark_local", 5), ("spark_cluster", 6)]:
        for fr in (0.1, 0.25, 0.5, 1):
            add("E1", tec, "csv", fr, 1, "carga_referencia", k * fr * 10,
                falha="falha_memoria" if (tec == "pandas" and fr == 1) else None)
    for n, t in [(1, 30), (2, 18), (3, 14), (4, 12)]:
        add("E3", "spark_cluster", "csv", 0.25, n, "carga_referencia", t)
    for fmt, tam in [("csv", 2400), ("parquet_snappy", 300), ("parquet_zstd", 220)]:
        add("E4", "spark_cluster", fmt, 1, 4, "escrita", 20, tam=tam)
        add("E4", "spark_cluster", fmt, 1, 4, "leitura_agregada", 2, tam=tam)
    for cam, t, tam in [("silver", 3.2, 400), ("gold", 2.2, 220), ("agregada", 0.15, 0.01)]:
        add("E6", "spark_cluster", cam, 1, 4, "taxa_uf_ano_turno1", t, tam=tam)
    for q in [f"C{i}" for i in range(1, 11)]:
        add("E9", "spark_sql", "", 1, 4, q, 1.2)
        add("E9", "supabase", "", 1, 1, q, 0.12, lat=21.0)
        add("E9", "mongodb_atlas", "", 1, 1, q, 0.7, lat=19.0)
        add("E10", "supabase", "", 1, 1, q, 0.16, srv=130.0, lat=21.0)
        add("E10", "mongodb_atlas", "", 1, 1, q, 0.72, srv=690.0, lat=19.0)
    d = pd.DataFrame(linhas)
    d["inicio_iso"] = "2026-12-02T07:04:58+0000"
    return d


# --------------------------------------------------------------------------------------------
# Funções puras
# --------------------------------------------------------------------------------------------

def test_mediana_quente_ignora_a_fria_e_separa_as_falhas(res):
    dados = g2.carregar_resultados(res)
    e1 = dados[dados["experimento"] == "E1"]
    m = g2.resumo_quente(e1, ["tecnologia", "fracao"])
    duck = m[(m["tecnologia"] == "duckdb") & (m["fracao"] == 0.1)].iloc[0]
    assert duck["n"] == 5  # só as 5 quentes
    assert duck["mediana"] == pytest.approx(3.0 * 1.03)  # a fria (3× mais lenta) ficou de fora
    pandas_cheio = m[(m["tecnologia"] == "pandas") & (m["fracao"] == 1.0)].iloc[0]
    assert pandas_cheio["falhas"] == 5 and np.isnan(pandas_cheio["mediana"])  # falha aparece, não some


def test_speedup_e_relativo_a_um_executor(res):
    dados = g2.carregar_resultados(res)
    sp = g2.speedup_por_executores(dados[dados["experimento"] == "E3"])
    assert sp.loc[sp["executores"] == 1, "speedup"].iloc[0] == pytest.approx(1.0)
    assert sp.loc[sp["executores"] == 4, "speedup"].iloc[0] == pytest.approx(30 / 12)


def test_media_movel_ponderada_pelos_aptos():
    df = pd.DataFrame({"ano": [2012, 2014, 2016], "sg_uf": ["AC"] * 3, "qt_aptos": [100, 100, 800],
                       "qt_abstencao": [10, 20, 400]})
    mm = g2.taxa_movel_uf(df, janela=3)
    assert mm.loc[mm["ano"] == 2016, "taxa_movel"].iloc[0] == pytest.approx(430 / 1000)  # não (0,1+0,2+0,5)/3
    assert mm.loc[mm["ano"] == 2014, "taxa_movel"].isna().all()  # sem janela completa não há média


# --------------------------------------------------------------------------------------------
# Figuras: PNG não vazio e título que afirma (sem "?")
# --------------------------------------------------------------------------------------------

def _confere(caminho, nome):
    assert caminho.exists() and caminho.stat().st_size > 5_000
    assert caminho.name.startswith(nome)
    titulo = g2.TITULOS[caminho.stem]
    assert titulo.strip() and not titulo.rstrip().endswith("?")


def test_figuras_geradas(tmp_path, c01, uf, geojson, c03, c04, mun, res):
    e = {"pasta": tmp_path}
    _confere(g2.fig_p2_01_serie_geral_municipal(c01=c01, **e), "p2_01_")
    _confere(g2.fig_p2_02_mapa_uf_por_eleicao(uf=uf, geojson=geojson, **e), "p2_02_")
    _confere(g2.fig_p2_03_calor_faixa_eleicao(c03=c03, **e), "p2_03_")
    _confere(g2.fig_p2_04_escolaridade_eleicao(c04=c04, **e), "p2_04_")
    _confere(g2.fig_p2_05_dispersao_pib_populacao(mun=mun, **e), "p2_05_")
    _confere(g2.fig_p2_06_ranking_ufs(uf=uf, **e), "p2_06_")
    _confere(g2.fig_p2_perf_01_tempo_por_fracao(res=res, **e), "p2_perf_01_")
    _confere(g2.fig_p2_perf_02_speedup(res=res, **e), "p2_perf_02_")
    _confere(g2.fig_p2_perf_03_tamanho_formato(res=res, **e), "p2_perf_03_")
    _confere(g2.fig_p2_perf_04_camadas(res=res, **e), "p2_perf_04_")
    _confere(g2.fig_p2_perf_05_consultas_nuvem(res=res, **e), "p2_perf_05_")


def test_mapa_interativo_html_autocontido_e_leve(tmp_path, uf, geojson):
    g2.fig_p2_02_mapa_uf_por_eleicao(uf=uf, geojson=geojson, pasta=tmp_path)
    html = tmp_path / "p2_mapa_interativo.html"
    assert html.exists() and 0 < html.stat().st_size < 10 * 1024 * 1024
    texto = html.read_text(encoding="utf-8")
    assert "plotly" in texto.lower() and "2024" in texto
    fig = g2.figura_mapa_interativo(uf, geojson)
    assert set(fig.data[0].locations) == set(UFS)  # o exterior (ZZ) não é UF do mapa
    assert len(fig.frames) == len(ANOS)  # uma moldura por eleição, para o seletor



def test_mapa_interativo_nao_perde_a_barra_de_cores_ao_mover_o_seletor(uf, geojson):
    fig = g2.figura_mapa_interativo(uf, geojson)
    assert fig.data[0].showscale is True
    for quadro in fig.frames:  # um quadro com showscale=False esconderia a barra no primeiro movimento do seletor
        assert all(t.showscale is not False for t in quadro.data), quadro.name


def test_mapa_interativo_tem_titulo_que_afirma_a_conclusao(uf, geojson):
    fig = g2.figura_mapa_interativo(uf, geojson)
    assert g2.titulo_mapa(g2._uf_t1(uf)) in fig.layout.title.text


# --------------------------------------------------------------------------------------------
# Títulos: o texto afirma exatamente o que os números mostram
# --------------------------------------------------------------------------------------------

def test_titulo_serie_cita_inicio_fim_e_pico():
    c01 = pd.DataFrame({"ano": [2012, 2014, 2020, 2024], "nr_turno": 1, "tipo_eleicao": ["municipal", "geral", "municipal", "municipal"],
                        "qt_aptos": 1000, "qt_abstencao": [164, 193, 231, 217], "taxa_abstencao": [0.164, 0.193, 0.231, 0.217]})
    assert g2.titulo_serie(c01) == ("A abstenção no 1º turno passou de 16,4% em 2012 para 21,7% em 2024, "
                                    "com pico de 23,1% em 2020")


def test_titulo_calor_faixa_usa_maior_e_menor_da_ultima_eleicao():
    m = pd.DataFrame({2022: [0.20, 0.15, 0.60], 2024: [0.10, 0.15, 0.50]}, index=["16–17", "18–24", "70+"])
    assert g2.titulo_calor_faixa(m) == ("A faixa de 70+ anos tem a maior abstenção em todas as eleições: 50,0% em 2024, "
                                        "5,0 vezes a de 16–17 anos (10,0%)")


def test_titulo_e1_ordena_os_dois_spark_do_menor_para_o_maior():
    m = pd.DataFrame({"tecnologia": ["duckdb", "spark_local", "spark_cluster"], "fracao": 1.0, "mediana": [21.4, 54.2, 50.6]})
    t = g2.titulo_e1(m, "neste host")
    assert "o Spark 51 a 54 s" in t and "DuckDB levou 21 s" in t  # com o cluster mais rápido, "54 a 51" estaria invertido


def test_titulo_nuvem_usa_os_extremos_e_nao_a_mediana():
    consultas = ["C1", "C2", "C3"]
    linhas = []
    for tec, fracoes in [("supabase", [0.80, 0.85, 0.894]), ("mongodb_atlas", [0.95, 0.97, 0.996])]:
        for q, f in zip(consultas, fracoes):
            linhas.append(dict(tecnologia=tec, consulta=q, total=1.0, servidor=f, rede=0.02, resto=0.0))
    partes = pd.DataFrame(linhas)
    tot = pd.DataFrame({"supabase": [0.1, 0.2, 0.4], "mongodb_atlas": [0.6, 0.7, 11.1], "spark_sql": [0.9, 1.0, 1.9]}, index=consultas)
    t = g2.titulo_nuvem(tot, partes)
    assert "de 80,0% a 89,4%" in t and "de 95,0% a 99,6%" in t  # a mediana (85% e 97%) não pode virar "no máximo"
    assert "no máximo" not in t

"""Testes TDD da camada Gold (esquema estrela, agregadas e as 10 consultas) em PySpark local.

A Silver de teste vem de `spark.silver.limpar()` sobre as amostras de `tests/fixtures`, com as
mesmas tabelas IBGE pequenas do `test_silver.py` (importadas, não duplicadas). Os testes usam o
catálogo em memória e um destino temporário, no banco `dw` (as consultas citam `dw.*` literalmente).
"""
from __future__ import annotations

import pandas as pd
import pytest

from src.config import ENCODING, SEP
from src.agregacao import _marcar_outliers

from test_silver import (  # noqa: E402  (tests/spark entra no sys.path pelo modo de importação padrão)
    FIXTURE_2014,
    FIXTURE_2024,
    _fixtures_ibge_pandas,
    _ibge_para_spark,
    _montar_bronze_local,
)

BANCO = "dw"
DIMENSOES = [
    "dim_tempo",
    "dim_local",
    "dim_faixa_etaria",
    "dim_escolaridade",
    "dim_perfil_demografico",
]
FKS = ["sk_tempo", "sk_local", "sk_faixa_etaria", "sk_escolaridade", "sk_perfil"]


def _silver_fixture(spark, tmp_path):
    """Silver de fixture: 2024 com exterior, faixa nula e um 2º município; mais 2014 (2 turnos)."""
    from spark.silver import ler_bronze, limpar

    base = pd.read_csv(FIXTURE_2024, sep=SEP, encoding=ENCODING, dtype=str).iloc[:10].copy()
    col = base.columns.get_loc
    # linha 2: faixa etária inválida (-3) -> cd_faixa_etaria nulo -> sk_faixa_etaria = 0
    base.iloc[2, col("CD_FAIXA_ETARIA")] = "-3"
    base.iloc[2, col("DS_FAIXA_ETARIA")] = "Inválido"
    # linha 3: exterior (ZZ) com código de município próprio e sem código IBGE
    base.iloc[3, col("SG_UF")] = "ZZ"
    base.iloc[3, col("CD_MUNICIPIO")] = "29998"
    base.iloc[3, col("NM_MUNICIPIO")] = "EXTERIOR"
    # linhas 4 a 6: segundo município (MG, 40134 -> 3106200)
    for i in (4, 5, 6):
        base.iloc[i, col("SG_UF")] = "MG"
        base.iloc[i, col("CD_MUNICIPIO")] = "40134"
        base.iloc[i, col("NM_MUNICIPIO")] = "BELO HORIZONTE"
    # linha 7: gênero e estado civil sentinela (0) -> membro do junk com chave parcial nula
    base.iloc[7, col("CD_GENERO")] = "0"
    base.iloc[7, col("DS_GENERO")] = "NÃO INFORMADO"
    base.iloc[7, col("CD_ESTADO_CIVIL")] = "0"
    base.iloc[7, col("DS_ESTADO_CIVIL")] = "NÃO INFORMADO"
    csv_2024 = tmp_path / "gold_2024.csv"
    base.to_csv(csv_2024, sep=SEP, encoding=ENCODING, index=False)

    bronze = tmp_path / "bronze"
    _montar_bronze_local(bronze, 2024, csv_2024)
    _montar_bronze_local(bronze, 2014, FIXTURE_2014)

    depara, populacao, pib = _fixtures_ibge_pandas()
    ibge = _ibge_para_spark(spark, depara, populacao, pib)
    bruto = ler_bronze(spark, [2014, 2024], inferir=False, base=bronze.as_uri())
    return limpar(bruto, ibge)


@pytest.fixture(scope="module")
def gold(spark, tmp_path_factory):
    """Constrói a Gold de fixture uma vez por módulo e a derruba no fim."""
    from warehouse.gold import construir_gold

    pasta = tmp_path_factory.mktemp("gold")
    silver = _silver_fixture(spark, pasta).cache()
    silver.count()
    spark.sql(f"DROP DATABASE IF EXISTS {BANCO} CASCADE")
    construir_gold(spark, silver=silver, destino=(pasta / "dw").as_uri(), banco=BANCO)
    try:
        yield {"silver": silver, "destino": pasta / "dw"}
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {BANCO} CASCADE")
        silver.unpersist()


def _t(nome: str) -> str:
    return f"{BANCO}.{nome}"


def test_fato_nao_perde_linhas(spark, gold):
    fato = spark.table(_t("fato_comparecimento"))
    assert fato.count() == gold["silver"].count() > 0
    for fk in FKS:
        assert fato.filter(fato[fk].isNull()).count() == 0, f"{fk} nula na fato"
    assert fato.columns[-1] == "ano", "a coluna de partição `ano` é a última da fato"
    assert fato.columns[: len(FKS)] == FKS
    # Todas as sk da fato existem na dimensão correspondente
    pares = {
        "sk_tempo": "dim_tempo",
        "sk_local": "dim_local",
        "sk_faixa_etaria": "dim_faixa_etaria",
        "sk_escolaridade": "dim_escolaridade",
        "sk_perfil": "dim_perfil_demografico",
    }
    for fk, dim in pares.items():
        orfas = fato.join(spark.table(_t(dim)), on=fk, how="left_anti").count()
        assert orfas == 0, f"{fk} aponta para fora de {dim}"
    # Medidas somadas em bigint iguais às da Silver
    silver = gold["silver"]
    assert (
        fato.agg({"qt_aptos": "sum"}).first()[0] == silver.agg({"qt_aptos": "sum"}).first()[0]
    )


def test_sk_zero_nao_informado(spark, gold):
    for dim in DIMENSOES:
        sk = spark.table(_t(dim)).columns[0]
        zero = spark.table(_t(dim)).filter(f"{sk} = 0").collect()
        assert len(zero) == 1, f"{dim} deve ter exatamente um membro sk = 0"
        rotulos = [v for v in zero[0].asDict().values() if isinstance(v, str)]
        assert "NÃO INFORMADO" in rotulos, f"{dim}: membro 0 sem o rótulo NÃO INFORMADO"
        total = spark.table(_t(dim)).count()
        distintos = spark.table(_t(dim)).select(sk).distinct().count()
        assert total == distintos, f"{dim}: sk repetida"

    # Exterior entra em dim_local com membro próprio e código IBGE nulo (não vai para sk = 0)
    ext = spark.table(_t("dim_local")).filter("exterior").collect()
    assert len(ext) == 1
    assert ext[0]["sk_local"] != 0
    assert ext[0]["cd_municipio_ibge"] is None
    assert ext[0]["cd_municipio_tse"] == "29998"
    # Município comum: código IBGE preenchido
    bh = spark.table(_t("dim_local")).filter("cd_municipio_tse = '40134'").first()
    assert bh["cd_municipio_ibge"] == "3106200"

    # Faixa etária nula na Silver vai para sk_faixa_etaria = 0 na fato
    silver = gold["silver"]
    nulas = silver.filter("cd_faixa_etaria IS NULL").count()
    assert nulas > 0, "a fixture precisa ter ao menos uma faixa nula"
    fato = spark.table(_t("fato_comparecimento"))
    assert fato.filter("sk_faixa_etaria = 0").count() == nulas
    # e a linha do exterior não cai em sk_local = 0
    assert fato.filter("sk_local = 0").count() == 0

    # Gênero/estado civil sentinela: chave composta não nula por inteiro tem membro próprio
    perfil_nulo = silver.filter("cd_genero IS NULL OR cd_estado_civil IS NULL").count()
    assert perfil_nulo > 0
    assert fato.filter("sk_perfil = 0").count() == silver.filter(
        "cd_genero IS NULL AND cd_estado_civil IS NULL"
    ).count()


def test_chaves_substitutas_deterministicas(spark, gold):
    """sk vem de row_number() pela chave natural: 1, 2, 3... na ordem da chave."""
    tempo = spark.table(_t("dim_tempo")).filter("sk_tempo > 0").orderBy("sk_tempo").toPandas()
    assert tempo["sk_tempo"].tolist() == list(range(1, len(tempo) + 1))
    assert tempo[["ano", "nr_turno"]].values.tolist() == sorted(tempo[["ano", "nr_turno"]].values.tolist())
    local = spark.table(_t("dim_local")).filter("sk_local > 0").orderBy("sk_local").toPandas()
    assert local["sk_local"].tolist() == list(range(1, len(local) + 1))
    chaves = list(zip(local["cd_municipio_tse"], local["sg_uf"]))
    assert chaves == sorted(chaves)


def test_agregada_igual_fato(spark, gold):
    fato_por_turno = spark.sql(
        f"""
        SELECT t.ano, t.nr_turno, SUM(f.qt_abstencao) AS abst, SUM(f.qt_aptos) AS aptos
        FROM {_t('fato_comparecimento')} f JOIN {_t('dim_tempo')} t ON f.sk_tempo = t.sk_tempo
        GROUP BY t.ano, t.nr_turno
        """
    ).toPandas()
    for tabela in ("agg_uf_eleicao_turno", "agg_municipio_eleicao_turno", "agg_perfil_eleicao"):
        agg = spark.sql(
            f"SELECT ano, nr_turno, SUM(qt_abstencao) AS abst, SUM(qt_aptos) AS aptos "
            f"FROM {_t(tabela)} GROUP BY ano, nr_turno"
        ).toPandas()
        junto = fato_por_turno.merge(agg, on=["ano", "nr_turno"], suffixes=("_f", "_a"))
        assert len(junto) == len(fato_por_turno) == len(agg), tabela
        assert (junto["abst_f"] == junto["abst_a"]).all(), tabela
        assert (junto["aptos_f"] == junto["aptos_a"]).all(), tabela
    # A taxa da agregada é a razão das somas
    uf = spark.table(_t("agg_uf_eleicao_turno")).toPandas()
    assert ((uf["qt_abstencao"] / uf["qt_aptos"]) - uf["taxa_abstencao"]).abs().max() < 1e-12


def test_taxa_razao_de_somas(spark, gold):
    """C1 devolve Σabst/Σaptos dentro do turno, nunca a média das taxas das células."""
    from warehouse.consultas import executar

    sk = spark.table(_t("dim_tempo")).filter("ano = 2024 AND nr_turno = 1").first()["sk_tempo"]
    sk_local = spark.table(_t("dim_local")).filter("cd_municipio_tse = '01007'").first()["sk_local"]

    def sintetica(linhas, nome):
        df = spark.createDataFrame(
            [(sk, sk_local, 0, 0, 0, 1, aptos, aptos - abst, abst, 0, 0, False, False, False, False, 2024)
             for aptos, abst in linhas],
            "sk_tempo int, sk_local int, sk_faixa_etaria int, sk_escolaridade int, sk_perfil int, "
            "nr_zona smallint, qt_aptos int, qt_comparecimento int, qt_abstencao int, "
            "qt_comparec_facultativo int, qt_abst_facultativo int, voto_facultativo boolean, "
            "tem_2o_turno boolean, inconsistente boolean, perfil_implausivel boolean, ano smallint",
        )
        df.createOrReplaceTempView(nome)
        return nome

    # 10/100 e 90/100 -> 100/200 = 0,5
    c1 = executar(spark, fato=sintetica([(100, 10), (100, 90)], "fato_sintetica_a"))["C1"]
    linha = c1[(c1["ano"] == 2024) & (c1["nr_turno"] == 1)]
    assert len(linha) == 1
    assert float(linha["taxa_abstencao"].iloc[0]) == pytest.approx(0.5)

    # Denominadores diferentes: 5/10 e 10/1000 -> 15/1010, e não a média (0,5 + 0,01) / 2
    c1 = executar(spark, fato=sintetica([(10, 5), (1000, 10)], "fato_sintetica_b"))["C1"]
    taxa = float(c1[(c1["ano"] == 2024) & (c1["nr_turno"] == 1)]["taxa_abstencao"].iloc[0])
    assert taxa == pytest.approx(15 / 1010, abs=1e-6)
    assert taxa != pytest.approx((0.5 + 0.01) / 2, abs=1e-3)


def test_c1_nao_soma_turnos(spark, gold):
    """Os dois turnos de 2014 aparecem em linhas separadas, cada um com a sua razão de somas."""
    from warehouse.consultas import executar

    c1 = executar(spark)["C1"]
    c14 = c1[c1["ano"] == 2014].sort_values("nr_turno")
    assert c14["nr_turno"].tolist() == [1, 2]
    fato = spark.sql(
        f"""
        SELECT t.nr_turno, SUM(f.qt_aptos) AS aptos, SUM(f.qt_abstencao) AS abst
        FROM {_t('fato_comparecimento')} f JOIN {_t('dim_tempo')} t ON f.sk_tempo = t.sk_tempo
        WHERE t.ano = 2014 GROUP BY t.nr_turno ORDER BY t.nr_turno
        """
    ).toPandas()
    for _, r in fato.iterrows():
        esperado = r["abst"] / r["aptos"]
        obtido = float(c14[c14["nr_turno"] == r["nr_turno"]]["taxa_abstencao"].iloc[0])
        assert obtido == pytest.approx(esperado, abs=1e-6)


def test_consultas_carregar_dez_blocos():
    from warehouse.consultas import carregar

    consultas = carregar()
    assert list(consultas) == [f"C{i}" for i in range(1, 11)]
    for cid, sql in consultas.items():
        assert "dw.fato_comparecimento" in sql, f"{cid} não cita a fato literalmente"
        assert "nr_turno" in sql, f"{cid} não filtra nem agrupa por nr_turno"
    # Regra de local única: exterior e sk_local = 0 fora de toda consulta que junta dim_local
    for cid, sql in consultas.items():
        if cid == "C7":  # só enxerga dw.ibge_municipio_ano (sem exterior e sem sk_local = 0)
            assert "dim_local" not in sql
            continue
        assert "l.exterior = FALSE" in sql, f"{cid} sem o filtro do exterior"
        assert "l.sk_local <> 0" in sql, f"{cid} sem o filtro de sk_local = 0"
        assert sql.count("JOIN dw.dim_local l") == sql.count("l.sk_local <> 0"), cid
    assert "RANK()" in consultas["C5"].upper()
    assert "NTILE(5)" in consultas["C7"].upper()
    assert "ibge_municipio_ano" in consultas["C7"]
    assert "LAG(" in consultas["C10"].upper()


def test_dez_consultas_executam(spark, gold, tmp_path):
    from warehouse.consultas import executar

    resultados = executar(spark, saida=tmp_path / "csv")
    assert list(resultados) == [f"C{i}" for i in range(1, 11)]
    for cid, df in resultados.items():
        assert isinstance(df, pd.DataFrame)
        assert len(df) > 0, f"{cid} sem linhas na fixture"
    assert sorted(p.name for p in (tmp_path / "csv").glob("*.csv")) == [f"C{i:02d}.csv" for i in range(1, 11)]
    # C5: ranking por eleição e turno começa em 1
    c5 = resultados["C5"]
    assert c5.groupby(["ano", "nr_turno"])["posicao"].min().eq(1).all()
    # C10: a primeira eleição de cada tipo/UF não tem anterior
    c10 = resultados["C10"]
    primeiro = c10.sort_values("ano").groupby(["tipo_eleicao", "sg_uf"]).head(1)
    assert primeiro["taxa_anterior"].isna().all()


def test_outlier_iqr_igual_pandas_por_ano_e_turno(spark):
    """O critério do `_marcar_outliers` do pandas, calculado por (ano, nr_turno) com `percentile`."""
    from warehouse.gold import marcar_outlier_iqr

    linhas = []
    for turno, deslocamento in ((1, 0.0), (2, 0.2)):
        for i in range(24):
            linhas.append((2018, turno, f"m{i}", False, 0.10 + deslocamento + i * 0.004))
        linhas.append((2018, turno, "alto", False, 0.95))
        linhas.append((2018, turno, "baixo", False, 0.0))
        linhas.append((2018, turno, "exterior", True, 0.99))
        linhas.append((2018, turno, "sem_taxa", False, None))
    pdf = pd.DataFrame(linhas, columns=["ano", "nr_turno", "cd", "exterior", "taxa_abstencao"])
    df = spark.createDataFrame(pdf.astype({"taxa_abstencao": "float64"}))
    obtido = marcar_outlier_iqr(df).toPandas().sort_values(["nr_turno", "cd"]).reset_index(drop=True)

    esperado = pdf.sort_values(["nr_turno", "cd"]).reset_index(drop=True)
    esperado["outlier_iqr"] = pd.concat(
        [_marcar_outliers(g.assign(exterior=g["exterior"])) for _, g in esperado.groupby(["ano", "nr_turno"])]
    ).sort_index()
    for cd, turno in [("alto", 1), ("baixo", 2), ("m3", 1)]:
        o = obtido[(obtido["cd"] == cd) & (obtido["nr_turno"] == turno)]["outlier_iqr"].iloc[0]
        e = esperado[(esperado["cd"] == cd) & (esperado["nr_turno"] == turno)]["outlier_iqr"].iloc[0]
        assert bool(o) == bool(e)
    assert obtido.loc[obtido["cd"] == "alto", "outlier_iqr"].all()
    assert obtido.loc[obtido["cd"] == "exterior", "outlier_iqr"].isna().all()
    assert obtido.loc[obtido["cd"] == "sem_taxa", "outlier_iqr"].isna().all()
    comparavel = obtido["outlier_iqr"].notna()
    assert comparavel.sum() == esperado["outlier_iqr"].notna().sum()
    assert (
        obtido.loc[comparavel, "outlier_iqr"].astype(bool).tolist()
        == esperado.loc[esperado["outlier_iqr"].notna(), "outlier_iqr"].astype(bool).tolist()
    )


def test_100k_e_nulos_da_municipal(spark, gold):
    mun = spark.table(_t("agg_municipio_eleicao_turno")).toPandas()
    ext = mun[mun["exterior"]]
    assert len(ext) > 0
    assert ext["abstencoes_por_100k_hab"].isna().all() and ext["outlier_iqr"].isna().all()
    # População nula (BH em 2024 não está na fixture do IBGE) -> 100 mil nulo, sem divisão por zero
    bh = mun[(mun["cd_municipio_tse"] == "40134") & (mun["ano"] == 2024)].iloc[0]
    assert pd.isna(bh["abstencoes_por_100k_hab"])
    # Bujari 2024: 12.917 habitantes
    bu = mun[(mun["cd_municipio_tse"] == "01007") & (mun["ano"] == 2024) & (mun["nr_turno"] == 1)].iloc[0]
    assert bu["populacao"] == 12917
    assert bu["abstencoes_por_100k_hab"] == pytest.approx(bu["qt_abstencao"] / 12917 * 100_000)


def test_csv_nao_transforma_inteiro_em_decimal(tmp_path):
    from warehouse.consultas import gravar_csv

    df = pd.DataFrame({"ano": [2018, 2022], "ano_anterior": [None, 2018.0], "taxa": [0.25, 0.5]})
    caminho = tmp_path / "x.csv"
    gravar_csv(df, caminho)
    assert caminho.read_text(encoding="utf-8").splitlines() == ["ano,ano_anterior,taxa", "2018,,0.25", "2022,2018,0.5"]

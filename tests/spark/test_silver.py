"""Testes TDD da camada Silver em PySpark (equivalência com pandas e leitura Bronze)."""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import pandas as pd
import pytest

from src import limpeza as mod_limpeza
from src.config import ENCODING, SEP
from src.limpeza import COLUNAS_2024, LogLimpeza, SCHEMA_SILVER, limpar_particao

FIXTURES = Path(__file__).resolve().parent.parent / "fixtures"
FIXTURE_2024 = FIXTURES / "amostra_tse.csv"
FIXTURE_2014 = FIXTURES / "amostra_tse_2014.csv"

CHAVE_ORDENACAO = [
    "ano",
    "nr_turno",
    "sg_uf",
    "cd_municipio",
    "nr_zona",
    "cd_genero",
    "cd_estado_civil",
    "cd_faixa_etaria",
    "cd_grau_escolaridade",
]


def _fixtures_ibge_pandas() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Pequenas tabelas IBGE compartilhadas entre os lados pandas e Spark."""
    depara = pd.DataFrame(
        {
            "cd_municipio_tse": ["01007", "40134", "15047"],
            "cd_municipio_ibge": ["1200138", "3106200", "1504752"],
        }
    )
    populacao = pd.DataFrame(
        {
            "cd_municipio_ibge": ["1200138", "1200138", "3106200", "1504752", "5101837"],
            "ano": [2014, 2024, 2022, 2012, 2024],
            "populacao": pd.array([9173, 12917, 2315560, 14500, pd.NA], dtype="Int64"),
            "fonte_populacao": [
                "estimativa_6579",
                "estimativa_6579",
                "censo_4709",
                "estimativa_6579",
                "estimativa_6579",
            ],
        }
    )
    pib = pd.DataFrame(
        {
            "cd_municipio_ibge": ["1200138", "1200138", "3106200", "1504752"],
            "ano": [2014, 2023, 2022, 2012],
            "pib_mil_reais": [110000.0, 295432.0, 105829675.0, float("nan")],
            "pib_per_capita": [11991.71, 22871.56, 45703.71, float("nan")],
            "ano_eleicao": [2014, 2024, 2022, 2012],
        }
    )
    return depara, populacao, pib


def _ibge_para_spark(spark, depara: pd.DataFrame, populacao: pd.DataFrame, pib: pd.DataFrame) -> dict:
    """Converte as fixtures IBGE pandas para DataFrames Spark (preservando nulos)."""
    from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

    pop_schema = StructType(
        [
            StructField("cd_municipio_ibge", StringType(), True),
            StructField("ano", LongType(), True),
            StructField("populacao", LongType(), True),
            StructField("fonte_populacao", StringType(), True),
        ]
    )
    pop_rows = [
        (
            r.cd_municipio_ibge,
            int(r.ano),
            None if pd.isna(r.populacao) else int(r.populacao),
            r.fonte_populacao,
        )
        for r in populacao.itertuples(index=False)
    ]
    pib_schema = StructType(
        [
            StructField("cd_municipio_ibge", StringType(), True),
            StructField("ano", LongType(), True),
            StructField("pib_mil_reais", DoubleType(), True),
            StructField("pib_per_capita", DoubleType(), True),
            StructField("ano_eleicao", LongType(), True),
        ]
    )
    pib_rows = [
        (
            r.cd_municipio_ibge,
            int(r.ano),
            float(r.pib_mil_reais),  # mantém NaN para testar conversão NaN -> NULL
            float(r.pib_per_capita),
            int(r.ano_eleicao),
        )
        for r in pib.itertuples(index=False)
    ]
    return {
        "depara": spark.createDataFrame(depara),
        "populacao": spark.createDataFrame(pop_rows, schema=pop_schema),
        "pib": spark.createDataFrame(pib_rows, schema=pib_schema),
    }


def _montar_bronze_local(pasta: Path, ano: int, csv_origem: Path, data_ingestao: str = "2026-12-02T00:32:37+00:00") -> Path:
    ano_dir = pasta / f"ano={ano}"
    ano_dir.mkdir(parents=True, exist_ok=True)
    destino = ano_dir / csv_origem.name
    shutil.copy2(csv_origem, destino)
    manifesto = [
        {
            "arquivo_origem": csv_origem.name,
            "url": f"https://cdn.tse.jus.br/teste_{ano}.zip",
            "data_ingestao": data_ingestao,
            "bytes": destino.stat().st_size,
            "linhas": max(len(destino.read_bytes().splitlines()) - 1, 0),
        }
    ]
    (ano_dir / "_manifesto.json").write_text(json.dumps(manifesto), encoding="utf-8")
    return pasta


def _normalizar_para_comparacao(df: pd.DataFrame, colunas: list[str]) -> pd.DataFrame:
    out = df[colunas].copy()
    for col in out.columns:
        if isinstance(out[col].dtype, pd.CategoricalDtype):
            out[col] = out[col].astype("object")
        elif pd.api.types.is_datetime64_any_dtype(out[col]):
            out[col] = out[col].dt.date
    out = out.sort_values(CHAVE_ORDENACAO, kind="mergesort", na_position="first").reset_index(drop=True)
    return out


def _comparar_silver(df_spark_pd: pd.DataFrame, df_pandas: pd.DataFrame) -> None:
    colunas = list(SCHEMA_SILVER.names) + ["ano", "sg_uf"]
    assert set(df_spark_pd.columns) == set(colunas)
    assert len(df_spark_pd) == len(df_pandas)

    sp = _normalizar_para_comparacao(df_spark_pd, colunas)
    pd_ref = _normalizar_para_comparacao(df_pandas, colunas)

    qt_cols = [c for c in SCHEMA_SILVER.names if c.startswith("qt_")]
    for c in qt_cols:
        assert sp[c].sum() == pd_ref[c].sum(), f"soma divergente em {c}"

    for col in colunas:
        s_sp = sp[col]
        s_pd = pd_ref[col]
        nulos_sp = s_sp.isna().tolist()
        nulos_pd = s_pd.isna().tolist()
        assert nulos_sp == nulos_pd, f"máscara de nulos divergente em {col}: {nulos_sp} != {nulos_pd}"
        mascara = ~s_sp.isna()
        if not mascara.any():
            continue
        vals_sp = s_sp[mascara].tolist()
        vals_pd = s_pd[mascara].tolist()
        if col == "pib_per_capita":
            assert vals_sp == pytest.approx(vals_pd, rel=1e-9), f"valores divergentes em {col}"
        else:
            assert vals_sp == vals_pd, f"valores divergentes em {col}: {vals_sp[:5]} != {vals_pd[:5]}"


@pytest.mark.parametrize(
    ("fixture_csv", "ano"),
    [
        (FIXTURE_2024, 2024),
        (FIXTURE_2014, 2014),
    ],
)
def test_silver_spark_igual_pandas(spark, tmp_path, monkeypatch, fixture_csv, ano):
    from spark.silver import ler_bronze, limpar

    depara, populacao, pib = _fixtures_ibge_pandas()
    monkeypatch.setattr(mod_limpeza, "_tabelas_ibge", lambda: (depara, populacao, pib))

    bronze_pd = pd.read_csv(fixture_csv, sep=SEP, encoding=ENCODING, dtype=str)
    bronze_pd["ano"] = ano
    silver_pd = limpar_particao(bronze_pd, LogLimpeza())

    bronze_dir = _montar_bronze_local(tmp_path / "bronze", ano, fixture_csv)
    df_bronze_sp = ler_bronze(spark, [ano], inferir=False, base=bronze_dir.as_uri())
    ibge_sp = _ibge_para_spark(spark, depara, populacao, pib)
    silver_sp = limpar(df_bronze_sp, ibge_sp).toPandas()

    _comparar_silver(silver_sp, silver_pd)


def test_silver_spark_igual_pandas_casos_borda(spark, tmp_path, monkeypatch):
    """Cobre sentinelas (0, -3, #NULO#), ZZ, DEPARA_EXTRA, PIB NaN de 2012, voto facultativo nulo e inconsistentes."""
    from spark.silver import ler_bronze, limpar

    depara, populacao, pib = _fixtures_ibge_pandas()
    monkeypatch.setattr(mod_limpeza, "_tabelas_ibge", lambda: (depara, populacao, pib))

    base_pd = pd.read_csv(FIXTURE_2024, sep=SEP, encoding=ENCODING, dtype=str).iloc[:6].copy()
    # 0: célula partida (duplicada com linha 1)
    base_pd.iloc[1] = base_pd.iloc[0]
    # 2: sentinelas (cd_genero=0, cd_faixa_etaria=-3 com Inválido, escolaridade=#NULO#)
    base_pd.iloc[2, base_pd.columns.get_loc("CD_GENERO")] = "0"
    base_pd.iloc[2, base_pd.columns.get_loc("DS_GENERO")] = "NÃO INFORMADO"
    base_pd.iloc[2, base_pd.columns.get_loc("CD_FAIXA_ETARIA")] = "-3"
    base_pd.iloc[2, base_pd.columns.get_loc("DS_FAIXA_ETARIA")] = "Inválido"
    base_pd.iloc[2, base_pd.columns.get_loc("CD_GRAU_ESCOLARIDADE")] = "#NULO#"
    base_pd.iloc[2, base_pd.columns.get_loc("DS_GRAU_ESCOLARIDADE")] = "#NULO#"
    # 3: exterior ZZ
    base_pd.iloc[3, base_pd.columns.get_loc("SG_UF")] = "ZZ"
    base_pd.iloc[3, base_pd.columns.get_loc("CD_MUNICIPIO")] = "29998"
    base_pd.iloc[3, base_pd.columns.get_loc("NM_MUNICIPIO")] = "EXTERIOR"
    # 4: Boa Esperança do Norte (DEPARA_EXTRA 73709 -> 5101837) + perfil implausível (17 anos + superior)
    base_pd.iloc[4, base_pd.columns.get_loc("SG_UF")] = "MT"
    base_pd.iloc[4, base_pd.columns.get_loc("CD_MUNICIPIO")] = "73709"
    base_pd.iloc[4, base_pd.columns.get_loc("CD_FAIXA_ETARIA")] = "1700"
    base_pd.iloc[4, base_pd.columns.get_loc("DS_FAIXA_ETARIA")] = "17 anos"
    base_pd.iloc[4, base_pd.columns.get_loc("CD_GRAU_ESCOLARIDADE")] = "8"
    base_pd.iloc[4, base_pd.columns.get_loc("DS_GRAU_ESCOLARIDADE")] = "SUPERIOR COMPLETO"
    # 5: 2012 com PIB NaN (município 15047 -> IBGE 1504752) + linha inconsistente
    linha_2012 = base_pd.iloc[[5]].copy()
    linha_2012["ANO_ELEICAO"] = "2012"
    linha_2012["SG_UF"] = "PA"
    linha_2012["CD_MUNICIPIO"] = "15047"
    linha_2012["QT_APTOS"] = "99"
    linha_2012["QT_COMPARECIMENTO"] = "1"
    linha_2012["QT_ABSTENCAO"] = "1"
    base_2024 = base_pd.iloc[:5].copy()

    csv_2024 = tmp_path / "borda_2024.csv"
    csv_2012 = tmp_path / "borda_2012.csv"
    base_2024.to_csv(csv_2024, sep=SEP, encoding=ENCODING, index=False)
    linha_2012.to_csv(csv_2012, sep=SEP, encoding=ENCODING, index=False)

    bronze_dir = tmp_path / "bronze"
    _montar_bronze_local(bronze_dir, 2024, csv_2024)
    _montar_bronze_local(bronze_dir, 2012, csv_2012)

    pd_2024 = limpar_particao(base_2024.assign(ano=2024), LogLimpeza())
    pd_2012 = limpar_particao(linha_2012.assign(ano=2012), LogLimpeza())
    silver_pd = pd.concat([pd_2024, pd_2012], ignore_index=True)

    df_bronze_sp = ler_bronze(spark, [2012, 2024], inferir=False, base=bronze_dir.as_uri())
    ibge_sp = _ibge_para_spark(spark, depara, populacao, pib)
    silver_sp = limpar(df_bronze_sp, ibge_sp).toPandas()

    _comparar_silver(silver_sp, silver_pd)
    # Verifica explicitamente que PIB NaN virou NULL (não NaN) no Spark
    linha_pa = silver_sp[silver_sp["ano"] == 2012].iloc[0]
    assert pd.isna(linha_pa["pib_mil_reais"])
    assert pd.isna(linha_pa["pib_per_capita"])
    assert bool(linha_pa["inconsistente"]) is True


def test_schema_explicito_sem_inferencia(spark, tmp_path):
    from pyspark.sql.types import StringType
    from spark.esquemas import SCHEMA_BRONZE_TSE
    from spark.silver import ler_bronze

    data_ing = "2026-12-02T00:54:00+00:00"
    bronze_dir = _montar_bronze_local(tmp_path / "bronze", 2024, FIXTURE_2024, data_ingestao=data_ing)

    sc = spark.sparkContext._jsc.sc()
    status_store = sc.statusStore()
    listener_bus = sc.listenerBus()
    listener_bus.waitUntilEmpty()
    jobs_antes = status_store.jobsList(None).size()
    df = ler_bronze(spark, [2024], inferir=False, base=bronze_dir.as_uri())
    listener_bus.waitUntilEmpty()
    jobs_depois = status_store.jobsList(None).size()

    assert jobs_depois == jobs_antes, "ler_bronze(inferir=False) não deve disparar job de inferência"
    assert all(isinstance(f.dataType, StringType) for f in df.schema.fields)
    for campo in SCHEMA_BRONZE_TSE.fieldNames():
        assert campo in df.columns
    assert "arquivo_origem" in df.columns
    assert "data_ingestao" in df.columns

    # Deve ler apenas os CSVs (30 linhas de dados), ignorando _manifesto.json
    assert df.count() == 30
    amostra = df.select("arquivo_origem", "data_ingestao").first()
    assert amostra["arquivo_origem"].endswith("amostra_tse.csv")
    assert amostra["data_ingestao"] == data_ing

    # Com inferir=True deve disparar inferência de esquema (job > 0) e inferir colunas numéricas
    listener_bus.waitUntilEmpty()
    jobs_antes_inf = status_store.jobsList(None).size()
    df_inf = ler_bronze(spark, [2024], inferir=True, base=bronze_dir.as_uri())
    listener_bus.waitUntilEmpty()
    jobs_depois_inf = status_store.jobsList(None).size()
    assert jobs_depois_inf > jobs_antes_inf
    assert dict(df_inf.dtypes)["QT_APTOS"] != "string"


def test_layout_antigo_preenche_nulo(spark, tmp_path):
    """Fixture de 2014 (e versão sem as 12 colunas de 2024) preenche colunas ausentes com nulo."""
    from pyspark.sql import functions as F
    from spark.silver import ler_bronze, limpar

    depara, populacao, pib = _fixtures_ibge_pandas()
    ibge_sp = _ibge_para_spark(spark, depara, populacao, pib)

    # 1) Fixture oficial de 2014 (43 colunas com -1 nas dimensões de 2024)
    bronze_dir_43 = _montar_bronze_local(tmp_path / "bronze43", 2014, FIXTURE_2014)
    df_43 = ler_bronze(spark, [2014], inferir=False, base=bronze_dir_43.as_uri())
    silver_43 = limpar(df_43, ibge_sp)

    # 2) Versão em layout antigo (sem as 12 colunas exclusivas de 2024)
    pd_2014 = pd.read_csv(FIXTURE_2014, sep=SEP, encoding=ENCODING, dtype=str)
    cols_drop = [c.upper() for c in COLUNAS_2024]
    csv_antigo = tmp_path / "amostra_tse_2014_antigo.csv"
    pd_2014.drop(columns=cols_drop).to_csv(csv_antigo, sep=SEP, encoding=ENCODING, index=False)

    bronze_dir_31 = _montar_bronze_local(tmp_path / "bronze31", 2014, csv_antigo)
    df_31 = ler_bronze(spark, [2014], inferir=False, base=bronze_dir_31.as_uri())

    for col in cols_drop:
        assert col in df_31.columns
        nao_nulos = df_31.filter(F.col(col).isNotNull()).count()
        assert nao_nulos == 0, f"coluna ausente {col} deveria estar toda nula"

    # Garante ausência de deslocamento posicional: QT_APTOS continua igual
    assert (
        df_31.agg(F.sum(F.col("QT_APTOS").cast("long"))).first()[0]
        == df_43.agg(F.sum(F.col("QT_APTOS").cast("long"))).first()[0]
    )

    silver_31 = limpar(df_31, ibge_sp)
    _comparar_silver(silver_31.toPandas(), silver_43.toPandas())


def test_construir_e_validar_silver_local(spark, tmp_path):
    """Grava Silver particionada (Parquet zstd) e valida contra CSV de referência."""
    from spark.silver import construir_silver
    from spark.validar_silver import validar

    depara, populacao, pib = _fixtures_ibge_pandas()
    bronze_tse = _montar_bronze_local(tmp_path / "bronze_tse", 2024, FIXTURE_2024)
    bronze_ibge = tmp_path / "bronze_ibge"
    bronze_ibge.mkdir()
    depara.to_parquet(bronze_ibge / "depara_tse_ibge.parquet", index=False)
    populacao.to_parquet(bronze_ibge / "populacao_municipios.parquet", index=False)
    pib.to_parquet(bronze_ibge / "pib_municipios.parquet", index=False)

    destino_silver = tmp_path / "silver_tse"
    explain_path = tmp_path / "explain.txt"
    construir_silver(
        spark,
        anos=[2024],
        destino=destino_silver.as_uri(),
        bronze_tse=bronze_tse.as_uri(),
        bronze_ibge=bronze_ibge.as_uri(),
        salvar_explain=explain_path,
    )

    part_dir = destino_silver / "ano=2024" / "sg_uf=AC"
    assert part_dir.exists()
    assert list(part_dir.glob("*.parquet"))
    assert explain_path.exists() and len(explain_path.read_text(encoding="utf-8")) > 50

    # Monta referência pandas esperada
    bronze_pd = pd.read_csv(FIXTURE_2024, sep=SEP, encoding=ENCODING, dtype=str).assign(ano=2024)
    log = LogLimpeza()
    silver_pd = mod_limpeza.integrar_ibge(
        mod_limpeza.marcar_inconsistentes(
            mod_limpeza.derivar(
                mod_limpeza.remover_perfil_2024(
                    mod_limpeza.agregar_por_chave(
                        mod_limpeza.remover_redundantes(
                            mod_limpeza.tipar(
                                mod_limpeza.harmonizar_anos(
                                    mod_limpeza.tratar_sentinelas(
                                        mod_limpeza.padronizar_colunas(bronze_pd), log
                                    ),
                                    log,
                                )
                            ),
                            log,
                        ),
                        log,
                    ),
                    log,
                )
            ),
            log,
        ),
        log,
        depara=depara,
        populacao=populacao,
        pib=pib,
    )
    ref_df = pd.DataFrame(
        [
            {
                "ano": 2024,
                "sg_uf": "AC",
                "linhas": len(silver_pd),
                "qt_aptos": int(silver_pd["qt_aptos"].sum()),
                "qt_comparecimento": int(silver_pd["qt_comparecimento"].sum()),
                "qt_abstencao": int(silver_pd["qt_abstencao"].sum()),
            }
        ]
    )
    ref_csv = tmp_path / "ref.csv"
    ref_df.to_csv(ref_csv, index=False)

    aus_rows = []
    for col in [*SCHEMA_SILVER.names, "ano", "sg_uf"]:
        if col.startswith("ds_"):
            aus = (silver_pd[col].isna() | (silver_pd[col] == mod_limpeza.NAO_INFORMADO)).sum()
        else:
            aus = silver_pd[col].isna().sum()
        aus_rows.append(
            {
                "coluna": col,
                "pct_ausente_antes": 0.0,
                "pct_ausente_depois": round(100.0 * aus / len(silver_pd), 4),
            }
        )
    aus_csv = tmp_path / "ausentes.csv"
    pd.DataFrame(aus_rows).to_csv(aus_csv, index=False)

    val_csv = tmp_path / "validacao.csv"
    val_nulos_csv = tmp_path / "validacao_nulos.csv"

    res = validar(
        spark,
        silver_path=destino_silver.as_uri(),
        referencia_path=ref_csv,
        saida_path=val_csv,
        ausentes_path=aus_csv,
        saida_nulos_path=val_nulos_csv,
    )
    assert val_csv.exists()
    assert val_nulos_csv.exists()
    assert len(res) == 1
    assert bool(res["igual"].all())
    assert bool(res["nulos_igual"].all())
    assert res.loc[0, "nulos_divergentes"] == ""
    assert "nulos_pib_mil_reais" in res.columns
    nulos_df = res.attrs["validacao_nulos"]
    assert bool(nulos_df["nulos_igual"].all())

    # Divergência de nulos deve ficar visível em validar() e falhar no CLI (exit != 0)
    from spark import validar_silver as mod_validar

    aus_err = pd.DataFrame(aus_rows)
    aus_err.loc[aus_err["coluna"] == "cd_genero", "pct_ausente_depois"] = 99.99
    aus_err_csv = tmp_path / "ausentes_err.csv"
    aus_err.to_csv(aus_err_csv, index=False)

    res_err = validar(
        spark,
        silver_path=destino_silver.as_uri(),
        referencia_path=ref_csv,
        saida_path=tmp_path / "validacao_err.csv",
        ausentes_path=aus_err_csv,
    )
    assert bool(res_err["nulos_igual"].all()) is False
    assert "cd_genero" in str(res_err.loc[0, "nulos_divergentes"])

    class _SessaoSemStop:
        def __init__(self, real):
            self._real = real

        def __getattr__(self, item):
            return getattr(self._real, item)

        def stop(self):
            return None

    orig_criar = mod_validar.criar_sessao
    mod_validar.criar_sessao = lambda **kw: _SessaoSemStop(spark)
    try:
        with pytest.raises(SystemExit) as exc:
            mod_validar.main(
                [
                    "--silver",
                    destino_silver.as_uri(),
                    "--referencia",
                    str(ref_csv),
                    "--ausentes",
                    str(aus_err_csv),
                    "--saida",
                    str(tmp_path / "cli_val.csv"),
                    "--saida-nulos",
                    str(tmp_path / "cli_val_nulos.csv"),
                    "--master",
                    "local[2]",
                ]
            )
        assert exc.value.code != 0
    finally:
        mod_validar.criar_sessao = orig_criar


def test_construir_silver_overwrite_dinamico_preserva_outros_anos(spark, tmp_path):
    """Gravar um subconjunto de anos não apaga os demais nem duplica linhas ao regravar."""
    from spark.silver import construir_silver

    depara, populacao, pib = _fixtures_ibge_pandas()
    bronze_tse = _montar_bronze_local(tmp_path / "bronze_tse", 2024, FIXTURE_2024)
    _montar_bronze_local(bronze_tse, 2014, FIXTURE_2014)

    bronze_ibge = tmp_path / "bronze_ibge"
    bronze_ibge.mkdir()
    depara.to_parquet(bronze_ibge / "depara_tse_ibge.parquet", index=False)
    populacao.to_parquet(bronze_ibge / "populacao_municipios.parquet", index=False)
    pib.to_parquet(bronze_ibge / "pib_municipios.parquet", index=False)

    destino_silver = tmp_path / "silver_tse"

    # 1) Grava apenas 2024
    construir_silver(
        spark,
        anos=[2024],
        destino=destino_silver.as_uri(),
        bronze_tse=bronze_tse.as_uri(),
        bronze_ibge=bronze_ibge.as_uri(),
    )
    qtd_2024_inicial = spark.read.parquet(destino_silver.as_uri()).filter("ano = 2024").count()
    assert qtd_2024_inicial > 0

    # 2) Grava apenas 2014 — deve preservar ano=2024
    construir_silver(
        spark,
        anos=[2014],
        destino=destino_silver.as_uri(),
        bronze_tse=bronze_tse.as_uri(),
        bronze_ibge=bronze_ibge.as_uri(),
    )
    assert (destino_silver / "ano=2024").exists(), "gravação de 2014 apagou a partição ano=2024"
    assert (destino_silver / "ano=2014").exists()

    # 3) Regrava 2024 — não deve duplicar linhas nem apagar ano=2014
    construir_silver(
        spark,
        anos=[2024],
        destino=destino_silver.as_uri(),
        bronze_tse=bronze_tse.as_uri(),
        bronze_ibge=bronze_ibge.as_uri(),
    )
    df_final = spark.read.parquet(destino_silver.as_uri())
    assert (destino_silver / "ano=2014").exists()
    assert df_final.filter("ano = 2024").count() == qtd_2024_inicial
    assert df_final.filter("ano = 2014").count() > 0

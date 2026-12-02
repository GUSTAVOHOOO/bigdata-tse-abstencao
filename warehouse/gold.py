"""Camada Gold em PySpark: esquema estrela, tabelas agregadas e registro no catálogo (banco `dw`).

Lê a Silver (Parquet em `hdfs:///datalake/silver/tse`) e grava, em Parquet zstd e como tabelas do
catálogo, cinco dimensões, a tabela anual do IBGE, a fato `fato_comparecimento` (particionada por
`ano`) e três agregadas. Só funções nativas do Spark (nenhuma UDF Python, pandas_udf ou map em RDD).

Regras de modelagem:
- Grão da fato: célula de perfil = eleição/turno × município × zona × perfil. A zona é dimensão
  degenerada (`nr_zona` fica na fato).
- Chave substituta: `row_number()` ordenado pela chave natural, então é determinística. O membro
  `sk = 0` (rótulo `NÃO INFORMADO`) existe em toda dimensão e recebe só as chaves naturais nulas.
  Uma chave natural que existe (por exemplo o município do exterior, que tem código TSE mas não tem
  código IBGE) ganha membro próprio.
- A fato nunca perde linha e nunca tem chave estrangeira nula (`coalesce(sk, 0)`).
- Toda taxa é Σqt_abstencao / Σqt_aptos dentro de um turno: os aptos se repetem entre o 1º e o
  2º turno, então nenhuma agregada soma turnos. As somas são `bigint`.

Execução completa no cluster:
    docker compose exec -T jupyter python /repo/warehouse/gold.py
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

if __package__ in (None, ""):  # execução direta: python /repo/warehouse/gold.py
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from spark.sessao import criar_sessao
from src.config import REPORTS

HDFS_SILVER_TSE = "hdfs:///datalake/silver/tse"
HDFS_GOLD = "hdfs:///datalake/gold"
NAO_INFORMADO = "NÃO INFORMADO"

TABELAS = [
    "dim_tempo",
    "dim_local",
    "dim_faixa_etaria",
    "dim_escolaridade",
    "dim_perfil_demografico",
    "ibge_municipio_ano",
    "fato_comparecimento",
    "agg_uf_eleicao_turno",
    "agg_municipio_eleicao_turno",
    "agg_perfil_eleicao",
]

# Número de arquivos Parquet por ano da fato: ano × (sk_local mod 4).
_BALDES_SK_LOCAL = 4


def _ni() -> Column:
    return F.lit(NAO_INFORMADO)


def _com_membro_zero(
    spark: SparkSession, membros: DataFrame, sk: str, ordem: list[str], zero: dict[str, Column]
) -> DataFrame:
    """Numera os membros por `row_number()` na ordem da chave natural e acrescenta o `sk = 0`.

    As chaves substitutas começam em 1; o membro 0 (`NÃO INFORMADO`) vem do dicionário `zero`, e as
    colunas que ele não cita ficam nulas. `ordem` é a chave natural: nulos por último, para que a
    numeração não dependa da ordem de leitura.
    """
    janela = Window.orderBy(*[F.col(c).asc_nulls_last() for c in ordem])
    numerados = membros.withColumn(sk, F.row_number().over(janela).cast("int"))
    numerados = numerados.select(sk, *membros.columns)
    exprs = [
        (F.lit(0) if nome == sk else zero.get(nome, F.lit(None))).cast(tipo).alias(nome)
        for nome, tipo in numerados.dtypes
    ]
    return numerados.unionByName(spark.range(1).select(*exprs))


def construir_dimensoes(spark: SparkSession, silver: DataFrame) -> dict[str, DataFrame]:
    """Monta as cinco dimensões e a tabela anual do IBGE a partir da Silver."""
    s = silver

    tempo = (
        s.where(F.col("ano").isNotNull() & F.col("nr_turno").isNotNull())
        .groupBy(F.col("ano").cast("smallint").alias("ano"), F.col("nr_turno").cast("tinyint").alias("nr_turno"))
        .agg(
            F.max("data_turno").cast("date").alias("data_turno"),
            F.max("mes_ano").cast("string").alias("mes_ano"),
            F.max("tipo_eleicao").cast("string").alias("tipo_eleicao"),
        )
    )
    dim_tempo = _com_membro_zero(
        spark, tempo, "sk_tempo", ["ano", "nr_turno"], {"mes_ano": _ni(), "tipo_eleicao": _ni()}
    )

    local = (
        s.where(F.col("cd_municipio").isNotNull() & F.col("sg_uf").isNotNull())
        .groupBy(
            F.col("cd_municipio").cast("string").alias("cd_municipio_tse"),
            F.col("sg_uf").cast("string").alias("sg_uf"),
        )
        .agg(
            F.max_by("cd_municipio_ibge", "ano").cast("string").alias("cd_municipio_ibge"),
            F.max_by("nm_municipio", "ano").cast("string").alias("nm_municipio"),
            F.max("nm_regiao").cast("string").alias("nm_regiao"),
            F.coalesce(F.max("exterior"), F.lit(False)).alias("exterior"),
        )
        .withColumn(
            "nm_regiao",
            F.coalesce(F.col("nm_regiao"), F.when(F.col("exterior"), F.lit("Exterior")).otherwise(_ni())),
        )
        .select("cd_municipio_tse", "cd_municipio_ibge", "nm_municipio", "sg_uf", "nm_regiao", "exterior")
    )
    dim_local = _com_membro_zero(
        spark,
        local,
        "sk_local",
        ["cd_municipio_tse", "sg_uf"],
        {"nm_municipio": _ni(), "sg_uf": _ni(), "nm_regiao": _ni(), "exterior": F.lit(False)},
    )

    faixa = (
        s.where(F.col("cd_faixa_etaria").isNotNull())
        .groupBy(F.col("cd_faixa_etaria").cast("smallint").alias("cd_faixa_etaria"))
        .agg(
            F.coalesce(F.max("ds_faixa_etaria").cast("string"), _ni()).alias("ds_faixa_etaria"),
            F.coalesce(F.max("faixa_etaria_agrupada").cast("string"), _ni()).alias("faixa_etaria_agrupada"),
            F.coalesce(F.max("grupo_idade").cast("string"), _ni()).alias("grupo_idade"),
        )
    )
    dim_faixa = _com_membro_zero(
        spark,
        faixa,
        "sk_faixa_etaria",
        ["cd_faixa_etaria"],
        {"ds_faixa_etaria": _ni(), "faixa_etaria_agrupada": _ni(), "grupo_idade": _ni()},
    )

    escolaridade = (
        s.where(F.col("cd_grau_escolaridade").isNotNull())
        .groupBy(F.col("cd_grau_escolaridade").cast("tinyint").alias("cd_grau_escolaridade"))
        .agg(F.coalesce(F.max("ds_grau_escolaridade").cast("string"), _ni()).alias("ds_grau_escolaridade"))
    )
    dim_escolaridade = _com_membro_zero(
        spark, escolaridade, "sk_escolaridade", ["cd_grau_escolaridade"], {"ds_grau_escolaridade": _ni()}
    )

    # Junk dimension: o par (gênero, estado civil). Só o par totalmente nulo vai para o membro 0;
    # um par com um dos lados nulo (o outro existe) tem membro próprio.
    perfil = (
        s.where(F.col("cd_genero").isNotNull() | F.col("cd_estado_civil").isNotNull())
        .groupBy(
            F.col("cd_genero").cast("tinyint").alias("cd_genero"),
            F.col("cd_estado_civil").cast("tinyint").alias("cd_estado_civil"),
        )
        .agg(
            F.coalesce(F.max("ds_genero").cast("string"), _ni()).alias("ds_genero"),
            F.coalesce(F.max("ds_estado_civil").cast("string"), _ni()).alias("ds_estado_civil"),
        )
        .select("cd_genero", "ds_genero", "cd_estado_civil", "ds_estado_civil")
    )
    dim_perfil = _com_membro_zero(
        spark,
        perfil,
        "sk_perfil",
        ["cd_genero", "cd_estado_civil"],
        {"ds_genero": _ni(), "ds_estado_civil": _ni()},
    )

    return {
        "dim_tempo": dim_tempo.select("sk_tempo", "ano", "nr_turno", "data_turno", "mes_ano", "tipo_eleicao"),
        "dim_local": dim_local.select(
            "sk_local", "cd_municipio_tse", "cd_municipio_ibge", "nm_municipio", "sg_uf", "nm_regiao", "exterior"
        ),
        "dim_faixa_etaria": dim_faixa.select(
            "sk_faixa_etaria", "cd_faixa_etaria", "ds_faixa_etaria", "faixa_etaria_agrupada", "grupo_idade"
        ),
        "dim_escolaridade": dim_escolaridade.select(
            "sk_escolaridade", "cd_grau_escolaridade", "ds_grau_escolaridade"
        ),
        "dim_perfil_demografico": dim_perfil.select(
            "sk_perfil", "cd_genero", "ds_genero", "cd_estado_civil", "ds_estado_civil"
        ),
    }


def construir_ibge_municipio_ano(silver: DataFrame, dim_local: DataFrame) -> DataFrame:
    """População e PIB por município e ano (um registro por `sk_local` × `ano`), sem o exterior.

    Só entram municípios com código IBGE. `populacao` é semiaditiva (soma entre municípios, não
    entre anos) e `pib_per_capita` não é aditiva.
    """
    anual = (
        silver.where(F.col("cd_municipio_ibge").isNotNull())
        .groupBy(
            F.col("cd_municipio").cast("string").alias("cd_municipio_tse"),
            F.col("sg_uf").cast("string").alias("sg_uf"),
            F.col("ano").cast("smallint").alias("ano"),
        )
        .agg(
            F.max("populacao").cast("int").alias("populacao"),
            F.max("fonte_populacao").cast("string").alias("fonte_populacao"),
            F.max("pib_mil_reais").cast("bigint").alias("pib_mil_reais"),
            F.max("ano_pib").cast("smallint").alias("ano_pib"),
            F.max("pib_per_capita").cast("double").alias("pib_per_capita"),
        )
    )
    chaves = dim_local.select("sk_local", "cd_municipio_tse", "sg_uf")
    return anual.join(F.broadcast(chaves), on=["cd_municipio_tse", "sg_uf"], how="inner").select(
        "sk_local", "ano", "populacao", "fonte_populacao", "pib_mil_reais", "ano_pib", "pib_per_capita"
    )


def construir_fato(silver: DataFrame, dims: dict[str, DataFrame]) -> DataFrame:
    """Fato no grão da Silver: as cinco chaves, a zona, as medidas e a coluna de partição `ano`."""
    t = dims["dim_tempo"].select(
        F.col("ano").alias("t_ano"), F.col("nr_turno").alias("t_turno"), "sk_tempo"
    ).where("sk_tempo > 0")
    loc = dims["dim_local"].select(
        F.col("cd_municipio_tse").alias("l_cd"), F.col("sg_uf").alias("l_uf"), "sk_local"
    ).where("sk_local > 0")
    fx = dims["dim_faixa_etaria"].select(F.col("cd_faixa_etaria").alias("f_cd"), "sk_faixa_etaria").where(
        "sk_faixa_etaria > 0"
    )
    es = dims["dim_escolaridade"].select(
        F.col("cd_grau_escolaridade").alias("e_cd"), "sk_escolaridade"
    ).where("sk_escolaridade > 0")
    pf = dims["dim_perfil_demografico"].select(
        F.col("cd_genero").alias("p_gen"), F.col("cd_estado_civil").alias("p_civil"), "sk_perfil"
    ).where("sk_perfil > 0")

    s = silver.select(
        F.col("ano").cast("smallint").alias("ano"),
        F.col("nr_turno").cast("tinyint").alias("nr_turno"),
        F.col("cd_municipio").cast("string").alias("cd_municipio"),
        F.col("sg_uf").cast("string").alias("sg_uf"),
        F.col("cd_faixa_etaria").cast("smallint").alias("cd_faixa_etaria"),
        F.col("cd_grau_escolaridade").cast("tinyint").alias("cd_grau_escolaridade"),
        F.col("cd_genero").cast("tinyint").alias("cd_genero"),
        F.col("cd_estado_civil").cast("tinyint").alias("cd_estado_civil"),
        F.col("nr_zona").cast("smallint").alias("nr_zona"),
        *[
            F.col(c).cast("int").alias(c)
            for c in ("qt_aptos", "qt_comparecimento", "qt_abstencao", "qt_comparec_facultativo", "qt_abst_facultativo")
        ],
        "voto_facultativo",
        "tem_2o_turno",
        "inconsistente",
        "perfil_implausivel",
    )

    j = (
        s.join(F.broadcast(t), (s["ano"] == t["t_ano"]) & (s["nr_turno"] == t["t_turno"]), "left")
        .join(F.broadcast(loc), (s["cd_municipio"] == loc["l_cd"]) & (s["sg_uf"] == loc["l_uf"]), "left")
        .join(F.broadcast(fx), s["cd_faixa_etaria"] == fx["f_cd"], "left")
        .join(F.broadcast(es), s["cd_grau_escolaridade"] == es["e_cd"], "left")
        # null-safe: um par com um lado nulo e o outro existente tem membro próprio na dimensão
        .join(
            F.broadcast(pf),
            s["cd_genero"].eqNullSafe(pf["p_gen"]) & s["cd_estado_civil"].eqNullSafe(pf["p_civil"]),
            "left",
        )
    )
    return j.select(
        F.coalesce("sk_tempo", F.lit(0)).cast("int").alias("sk_tempo"),
        F.coalesce("sk_local", F.lit(0)).cast("int").alias("sk_local"),
        F.coalesce("sk_faixa_etaria", F.lit(0)).cast("int").alias("sk_faixa_etaria"),
        F.coalesce("sk_escolaridade", F.lit(0)).cast("int").alias("sk_escolaridade"),
        F.coalesce("sk_perfil", F.lit(0)).cast("int").alias("sk_perfil"),
        "nr_zona",
        "qt_aptos",
        "qt_comparecimento",
        "qt_abstencao",
        "qt_comparec_facultativo",
        "qt_abst_facultativo",
        "voto_facultativo",
        "tem_2o_turno",
        "inconsistente",
        "perfil_implausivel",
        s["ano"].alias("ano"),
    )


def _taxa(abst: str = "qt_abstencao", aptos: str = "qt_aptos") -> Column:
    """Razão das somas já agregadas; nula quando não há aptos (sem divisão por zero)."""
    return F.when(F.col(aptos) > 0, F.col(abst).cast("double") / F.col(aptos).cast("double"))


def marcar_outlier_iqr(df: DataFrame) -> DataFrame:
    """Marca municípios com taxa fora de [Q1 − 1,5·IQR; Q3 + 1,5·IQR], por (`ano`, `nr_turno`).

    Reproduz `src.agregacao._marcar_outliers` (Parte 1), mas com um turno: os quartis usam só os
    municípios não exteriores com taxa definida, pelo método linear (`percentile` do Spark SQL é
    exato e interpola linearmente, como o `quantile` padrão do pandas; `percentile_approx` não serve).
    Exterior e taxa nula ficam com `outlier_iqr = NULL`. Espera `ano`, `nr_turno`, `exterior` e
    `taxa_abstencao`.
    """
    taxa = F.col("taxa_abstencao")
    valido = (~F.col("exterior")) & taxa.isNotNull() & (~F.isnan(taxa))
    ref = (
        df.where(valido)
        .groupBy("ano", "nr_turno")
        .agg(F.expr("percentile(taxa_abstencao, array(0.25D, 0.75D))").alias("_q"))
        .select("ano", "nr_turno", F.col("_q")[0].alias("_q1"), F.col("_q")[1].alias("_q3"))
    )
    j = df.join(F.broadcast(ref), on=["ano", "nr_turno"], how="left")
    amplitude = F.lit(1.5) * (F.col("_q3") - F.col("_q1"))
    fora = (taxa < F.col("_q1") - amplitude) | (taxa > F.col("_q3") + amplitude)
    return j.withColumn("outlier_iqr", F.when(valido, fora)).select(*df.columns, "outlier_iqr")


def construir_agregadas(spark: SparkSession, banco: str) -> dict[str, DataFrame]:
    """As três agregadas, calculadas sobre a fato gravada (assim igualam a fato por construção)."""
    fato = spark.table(f"{banco}.fato_comparecimento")
    tempo = F.broadcast(spark.table(f"{banco}.dim_tempo").select("sk_tempo", "nr_turno", "tipo_eleicao"))
    local = F.broadcast(spark.table(f"{banco}.dim_local"))
    faixa = F.broadcast(spark.table(f"{banco}.dim_faixa_etaria"))
    escol = F.broadcast(spark.table(f"{banco}.dim_escolaridade"))
    perfil = F.broadcast(spark.table(f"{banco}.dim_perfil_demografico"))
    ibge = F.broadcast(spark.table(f"{banco}.ibge_municipio_ano"))

    medidas = [
        F.sum("qt_aptos").cast("bigint").alias("qt_aptos"),
        F.sum("qt_comparecimento").cast("bigint").alias("qt_comparecimento"),
        F.sum("qt_abstencao").cast("bigint").alias("qt_abstencao"),
    ]

    base = fato.join(tempo, "sk_tempo").join(local, "sk_local")

    agg_uf = (
        base.groupBy("ano", "nr_turno", "tipo_eleicao", "sg_uf", "nm_regiao", "exterior")
        .agg(*medidas)
        .withColumn("taxa_abstencao", _taxa())
    )

    mun = (
        base.groupBy(
            "ano", "nr_turno", "tipo_eleicao", "sg_uf", "sk_local", "cd_municipio_tse",
            "cd_municipio_ibge", "nm_municipio", "nm_regiao", "exterior",
        )
        .agg(*medidas)
        .join(ibge, on=["sk_local", "ano"], how="left")
        .withColumn("taxa_abstencao", _taxa())
        # abstenções por 100 mil habitantes: nulo sem população (ou população <= 0)
        .withColumn(
            "abstencoes_por_100k_hab",
            F.when(
                F.col("populacao") > 0,
                F.col("qt_abstencao").cast("double") / F.col("populacao").cast("double") * F.lit(100000),
            ),
        )
    )
    mun = marcar_outlier_iqr(mun).select(
        "ano", "nr_turno", "tipo_eleicao", "sg_uf", "cd_municipio_tse", "cd_municipio_ibge",
        "nm_municipio", "nm_regiao", "exterior", "populacao", "fonte_populacao", "pib_per_capita",
        "qt_aptos", "qt_comparecimento", "qt_abstencao", "taxa_abstencao",
        "abstencoes_por_100k_hab", "outlier_iqr",
    )

    agg_perfil = (
        fato.join(tempo, "sk_tempo")
        .join(local.select("sk_local", "exterior"), "sk_local")
        .join(faixa.select("sk_faixa_etaria", "faixa_etaria_agrupada", "grupo_idade"), "sk_faixa_etaria")
        .join(escol.select("sk_escolaridade", "ds_grau_escolaridade"), "sk_escolaridade")
        .join(perfil.select("sk_perfil", "ds_genero"), "sk_perfil")
        .groupBy(
            "ano", "nr_turno", "tipo_eleicao", "faixa_etaria_agrupada", "grupo_idade",
            "ds_grau_escolaridade", "ds_genero", "exterior",
        )
        .agg(*medidas)
        .withColumn("taxa_abstencao", _taxa())
    )

    agg_uf = agg_uf.select(
        "ano", "nr_turno", "tipo_eleicao", "sg_uf", "nm_regiao", "exterior",
        "qt_aptos", "qt_comparecimento", "qt_abstencao", "taxa_abstencao",
    )
    agg_perfil = agg_perfil.select(
        "ano", "nr_turno", "tipo_eleicao", "faixa_etaria_agrupada", "grupo_idade",
        "ds_grau_escolaridade", "ds_genero", "exterior",
        "qt_aptos", "qt_comparecimento", "qt_abstencao", "taxa_abstencao",
    )
    return {
        "agg_uf_eleicao_turno": agg_uf,
        "agg_municipio_eleicao_turno": mun,
        "agg_perfil_eleicao": agg_perfil,
    }


def _gravar(
    df: DataFrame, banco: str, tabela: str, destino: str, particionar: str | None = None
) -> None:
    """Grava `df` como tabela externa Parquet (zstd) do catálogo, com o caminho em `destino/tabela`."""
    spark = df.sparkSession
    spark.sql(f"DROP TABLE IF EXISTS {banco}.{tabela}")
    escritor = (
        df.write.mode("overwrite")
        .format("parquet")
        .option("compression", "zstd")
        .option("path", f"{destino.rstrip('/')}/{tabela}")
    )
    if particionar:
        escritor = escritor.partitionBy(particionar)
    escritor.saveAsTable(f"{banco}.{tabela}")


def construir_gold(
    spark: SparkSession,
    *,
    silver: DataFrame | None = None,
    origem: str = HDFS_SILVER_TSE,
    destino: str = HDFS_GOLD,
    banco: str = "dw",
) -> None:
    """Constrói a Gold completa no banco `banco` do catálogo, com Parquet em `destino`.

    `silver` permite injetar um DataFrame (testes); sem ele, lê `origem`. A ordem importa: as
    dimensões e o IBGE primeiro, depois a fato, e as agregadas por último (lidas da fato gravada).
    """
    if silver is None:
        silver = spark.read.parquet(origem)

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {banco}")

    dims_df = construir_dimensoes(spark, silver)
    for nome, df in dims_df.items():
        _gravar(df, banco, nome, destino)
    dims = {nome: spark.table(f"{banco}.{nome}") for nome in dims_df}

    _gravar(construir_ibge_municipio_ano(silver, dims["dim_local"]), banco, "ibge_municipio_ano", destino)

    fato = construir_fato(silver, dims).repartition(
        F.col("ano"), F.pmod(F.col("sk_local"), F.lit(_BALDES_SK_LOCAL))
    )
    _gravar(fato, banco, "fato_comparecimento", destino, particionar="ano")

    for nome, df in construir_agregadas(spark, banco).items():
        _gravar(df, banco, nome, destino)


def contagens(spark: SparkSession, banco: str = "dw") -> dict[str, int]:
    """Número de linhas de cada tabela da Gold."""
    return {t: spark.table(f"{banco}.{t}").count() for t in TABELAS}


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Constrói a Gold (esquema estrela) e as 10 consultas")
    p.add_argument("--origem", default=HDFS_SILVER_TSE)
    p.add_argument("--destino", default=HDFS_GOLD)
    p.add_argument("--banco", default="dw")
    p.add_argument("--master", default="yarn")
    p.add_argument("--executores", type=int, default=None)
    p.add_argument("--overhead", default=None, help="Override opcional de spark.executor.memoryOverhead")
    p.add_argument("--saida", default=str(REPORTS / "consultas_gold"), help="Pasta dos CSVs C01..C10")
    p.add_argument("--sem-consultas", action="store_true")
    args = p.parse_args(argv)

    conf = {"spark.executor.memoryOverhead": args.overhead} if args.overhead else {}
    spark = criar_sessao("gold-tse-pyspark", master=args.master, executores=args.executores, conf=conf)
    try:
        t0 = time.perf_counter()
        construir_gold(spark, origem=args.origem, destino=args.destino, banco=args.banco)
        duracao = time.perf_counter() - t0
        print(f"[Gold] construída em {duracao:.1f} s (app_id={spark.sparkContext.applicationId})", flush=True)

        n_silver = spark.read.parquet(args.origem).count()
        cont = contagens(spark, args.banco)
        for tabela, n in cont.items():
            print(f"[Gold] {tabela}: {n:,} linhas", flush=True)
        print(f"[Gold] count(silver) = {n_silver:,}; count(fato) = {cont['fato_comparecimento']:,}; "
              f"iguais: {n_silver == cont['fato_comparecimento']}", flush=True)

        if not args.sem_consultas:
            from warehouse.consultas import executar

            t1 = time.perf_counter()
            resultados = executar(spark, fato=f"{args.banco}.fato_comparecimento", saida=args.saida)
            print(f"[Gold] consultas C1–C10 em {time.perf_counter() - t1:.1f} s", flush=True)
            for cid, df in resultados.items():
                print(f"[Gold] {cid}: {len(df):,} linhas", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

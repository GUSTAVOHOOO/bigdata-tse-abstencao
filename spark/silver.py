"""Camada Silver do TSE em PySpark (equivalente ao pipeline pandas de `src/limpeza.py`).

Todas as transformações usam apenas funções nativas da DataFrame API e Spark SQL
(nenhuma UDF Python, pandas_udf ou map em RDD), preservando a memória limitada
dos executores YARN. As regras de negócio e constantes são importadas diretamente
de `src.limpeza` e `src.config`.

Execução completa no cluster:
    docker compose exec jupyter python /repo/spark/silver.py
"""
from __future__ import annotations

import argparse
import contextlib
import csv
import functools
import io
import json
import sys
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ByteType,
    DoubleType,
    IntegerType,
    LongType,
    ShortType,
    StringType,
    StructField,
    StructType,
)

if __package__ in (None, ""):  # execução direta: python /repo/spark/silver.py
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from spark.esquemas import COLUNAS_BRONZE_TSE, SCHEMA_BRONZE_TSE
from spark.sessao import criar_sessao
from src.config import ANOS, ENCODING, REPORTS, SEP
from src.limpeza import (
    ANALFABETO,
    COLUNAS_2024,
    DATAS_TURNO,
    DEPARA_EXTRA,
    FAIXAS_AGRUPADAS,
    GRUPOS_IDADE,
    NAO_INFORMADO,
    REGIAO_UF,
    SCHEMA_SILVER,
    SUPERIOR_COMPLETO,
    TIPOS_CODIGO,
    padronizar_colunas,
    tipo_eleicao,
    valores_ausentes,
)

HDFS_BRONZE_TSE = "hdfs:///datalake/bronze/tse"
HDFS_BRONZE_IBGE = "hdfs:///datalake/bronze/ibge"
HDFS_SILVER_TSE = "hdfs:///datalake/silver/tse"
EXPLAIN_SILVER_PATH = REPORTS / "spark_explain_silver.txt"

_COLUNAS_REDUNDANTES = (
    "ano_eleicao",
    "dt_geracao",
    "hh_geracao",
    "arquivo_origem",
    "data_ingestao",
)

_MAPA_TIPO_SPARK = {
    "Int8": ByteType(),
    "Int16": ShortType(),
    "Int32": IntegerType(),
}


def _spark_encoding(encoding: str) -> str:
    """Normaliza o nome da codificação para o padrão reconhecido pela JVM."""
    if encoding.lower() in ("latin-1", "latin1", "iso-8859-1"):
        return "ISO-8859-1"
    return encoding


def _hadoop_fs_e_path(spark: SparkSession, uri: str):
    jvm = spark._jvm
    hconf = spark._jsc.hadoopConfiguration()
    hpath = jvm.org.apache.hadoop.fs.Path(uri)
    fs = hpath.getFileSystem(hconf)
    return fs, hpath


def _ler_texto_hadoop(spark: SparkSession, uri: str, encoding: str = "UTF-8") -> str | None:
    """Lê um arquivo pequeno (ex.: `_manifesto.json`) via Hadoop FileSystem sem job Spark."""
    fs, hpath = _hadoop_fs_e_path(spark, uri)
    if not fs.exists(hpath):
        return None
    jvm = spark._jvm
    stream = fs.open(hpath)
    try:
        leitor = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, encoding))
        linhas = []
        while True:
            linha = leitor.readLine()
            if linha is None:
                break
            linhas.append(linha)
        return "\n".join(linhas)
    finally:
        stream.close()


def _cabecalho_primeiro_csv(spark: SparkSession, pasta_uri: str) -> list[str] | None:
    """Lê apenas a linha de cabeçalho do primeiro CSV da pasta (0 jobs Spark)."""
    fs, hpath = _hadoop_fs_e_path(spark, pasta_uri)
    if not fs.exists(hpath):
        return None
    arquivos = sorted(
        st.getPath().toString()
        for st in fs.listStatus(hpath)
        if st.isFile() and st.getPath().getName().lower().endswith(".csv")
    )
    if not arquivos:
        return None
    jvm = spark._jvm
    _, csv_path = _hadoop_fs_e_path(spark, arquivos[0])
    stream = fs.open(csv_path)
    try:
        leitor = jvm.java.io.BufferedReader(
            jvm.java.io.InputStreamReader(stream, _spark_encoding(ENCODING))
        )
        primeira = leitor.readLine()
    finally:
        stream.close()
    if not primeira:
        return None
    return [c.strip().upper() for c in next(csv.reader([primeira], delimiter=SEP))]


def _coluna_data_ingestao(spark: SparkSession, pasta_uri: str) -> F.Column:
    """Lê `data_ingestao` do `_manifesto.json` do ano e devolve expressão Spark nativa."""
    texto = _ler_texto_hadoop(spark, f"{pasta_uri}/_manifesto.json")
    if not texto:
        return F.lit(None).cast(StringType())
    registros = json.loads(texto)
    if not registros:
        return F.lit(None).cast(StringType())
    datas = {r.get("data_ingestao") for r in registros if r.get("data_ingestao")}
    if len(datas) == 1:
        return F.lit(next(iter(datas))).cast(StringType())
    pares = []
    for reg in registros:
        nome = reg.get("arquivo_origem")
        ts = reg.get("data_ingestao")
        if nome and ts:
            pares.extend([F.lit(nome), F.lit(ts)])
    if not pares:
        return F.lit(None).cast(StringType())
    mapa = F.create_map(*pares)
    nome_arq = F.element_at(F.split(F.col("arquivo_origem"), "/"), -1)
    return mapa[nome_arq]


def ler_bronze(
    spark: SparkSession,
    anos: list[int],
    inferir: bool = False,
    base: str = HDFS_BRONZE_TSE,
) -> DataFrame:
    """Lê os CSVs da camada Bronze do TSE para os anos informados.

    Com `inferir=False` (padrão), usa o esquema explícito `SCHEMA_BRONZE_TSE`
    (todas as colunas como `StringType`), sem disparar job de inferência.
    Quando um ano tem layout antigo com menos colunas, o cabeçalho real do CSV é
    usado na leitura e as colunas ausentes de `SCHEMA_BRONZE_TSE` são preenchidas
    com nulo, evitando deslocamento posicional.

    Lê apenas os arquivos `*.csv` (ignora `_manifesto.json`) e acrescenta:
    - `ano`: ano da partição;
    - `arquivo_origem`: caminho do arquivo via `input_file_name()`;
    - `data_ingestao`: timestamp lido do `_manifesto.json` de cada ano.
    """
    if not anos:
        raise ValueError("anos não pode ser vazio")

    base_limpa = base.rstrip("/")
    enc = _spark_encoding(ENCODING)
    partes: list[DataFrame] = []

    for ano in anos:
        pasta_ano = f"{base_limpa}/ano={int(ano)}"
        glob_csv = f"{pasta_ano}/*.csv"
        leitor = (
            spark.read.option("header", "true")
            .option("sep", SEP)
            .option("encoding", enc)
        )

        if inferir:
            df_ano = leitor.option("inferSchema", "true").csv(glob_csv)
            ano_col = F.lit(int(ano))
        else:
            cabecalho = _cabecalho_primeiro_csv(spark, pasta_ano)
            if cabecalho and cabecalho != list(COLUNAS_BRONZE_TSE):
                schema_ano = StructType([StructField(c, StringType(), True) for c in cabecalho])
            else:
                schema_ano = SCHEMA_BRONZE_TSE
            df_ano = leitor.schema(schema_ano).csv(glob_csv)
            presentes = set(df_ano.columns)
            colunas_expr = [
                F.col(c) if c in presentes else F.lit(None).cast(StringType()).alias(c)
                for c in COLUNAS_BRONZE_TSE
            ]
            df_ano = df_ano.select(*colunas_expr)
            ano_col = F.lit(str(int(ano))).cast(StringType())

        df_ano = df_ano.withColumn("ano", ano_col).withColumn(
            "arquivo_origem", F.input_file_name()
        )
        df_ano = df_ano.withColumn("data_ingestao", _coluna_data_ingestao(spark, pasta_ano))
        partes.append(df_ano)

    if len(partes) == 1:
        return partes[0]
    return functools.reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), partes)


def ler_ibge(spark: SparkSession, base: str = HDFS_BRONZE_IBGE) -> dict[str, DataFrame]:
    """Lê as tabelas Parquet do IBGE da camada Bronze no HDFS."""
    base_limpa = base.rstrip("/")
    return {
        "depara": spark.read.parquet(f"{base_limpa}/depara_tse_ibge.parquet"),
        "populacao": spark.read.parquet(f"{base_limpa}/populacao_municipios.parquet"),
        "pib": spark.read.parquet(f"{base_limpa}/pib_municipios.parquet"),
    }


def _e_codigo(col: str) -> bool:
    return col.startswith("cd_") and col != "cd_municipio"


def _padronizar_colunas_spark(df: DataFrame) -> DataFrame:
    novos_nomes = list(padronizar_colunas(pd.DataFrame(columns=df.columns)).columns)
    return df.toDF(*novos_nomes)


def _tratar_sentinelas_spark(df: DataFrame) -> DataFrame:
    """Converte sentinelas em nulo nos `cd_*` e em `NÃO INFORMADO` nos `ds_*` correspondentes."""
    exprs: dict[str, F.Column] = {}
    colunas = set(df.columns)
    for col in [c for c in df.columns if _e_codigo(c)]:
        sent_cd = list(valores_ausentes(col))
        cd_str = F.col(col).cast(StringType())
        is_sent_cd = cd_str.isin(sent_cd)

        ds_col = "ds_" + col[3:]
        if ds_col in colunas:
            sent_ds = list(valores_ausentes(ds_col))
            ds_str = F.col(ds_col).cast(StringType())
            is_sent_ds = ds_str.isin(sent_ds)
            exprs[ds_col] = F.when(is_sent_cd | is_sent_ds, F.lit(NAO_INFORMADO)).otherwise(ds_str)

        exprs[col] = F.when(is_sent_cd, F.lit(None).cast(StringType())).otherwise(cd_str)

    if not exprs:
        return df
    return df.select(*[exprs[c].alias(c) if c in exprs else F.col(c) for c in df.columns])


def _harmonizar_rotulos_spark(df: DataFrame) -> DataFrame:
    """Passa todos os `ds_*` para maiúsculas e colapsa espaços extras."""
    exprs = []
    for c in df.columns:
        if c.startswith("ds_"):
            exprs.append(F.upper(F.trim(F.regexp_replace(F.col(c).cast(StringType()), r"\s+", " "))).alias(c))
        else:
            exprs.append(F.col(c))
    return df.select(*exprs)


def _tipar_spark(df: DataFrame) -> DataFrame:
    """Converte cada coluna para o tipo alvo do dicionário de dados (`SCHEMA_SILVER`)."""
    exprs = []
    for c in df.columns:
        if c.startswith("qt_"):
            exprs.append(F.col(c).cast(IntegerType()).alias(c))
        elif c in TIPOS_CODIGO or _e_codigo(c):
            alvo = _MAPA_TIPO_SPARK.get(TIPOS_CODIGO.get(c, "Int32"), IntegerType())
            exprs.append(F.col(c).cast(alvo).alias(c))
        elif c in ("ano", "ano_eleicao", "nr_zona"):
            exprs.append(F.col(c).cast(ShortType()).alias(c))
        elif c == "nr_turno":
            exprs.append(F.col(c).cast(ByteType()).alias(c))
        elif c == "cd_municipio":
            exprs.append(F.lpad(F.col(c).cast(StringType()), 5, "0").alias(c))
        elif c.startswith("ds_") or c in ("sg_uf", "nm_municipio"):
            exprs.append(F.col(c).cast(StringType()).alias(c))
        else:
            exprs.append(F.col(c))
    return df.select(*exprs)


def _remover_redundantes_e_agregar(df: DataFrame) -> DataFrame:
    """Descarta colunas redundantes e exclusivas de 2024 e soma `qt_*` pela chave completa.

    Como a soma é associativa, remover as 12 colunas exclusivas de 2024 e agregar
    uma única vez pela chave comum produz exatamente o mesmo conjunto de linhas e
    totais que `agregar_por_chave` seguida de `remover_perfil_2024` no pandas,
    evitando um segundo shuffle completo sobre 48,7 milhões de linhas.
    """
    if "ano" not in df.columns and "ano_eleicao" in df.columns:
        df = df.withColumn("ano", F.col("ano_eleicao").cast(ShortType()))

    descartar = [c for c in (*_COLUNAS_REDUNDANTES, *COLUNAS_2024) if c in df.columns]
    if descartar:
        df = df.drop(*descartar)

    # Garante todas as colunas qt_* de SCHEMA_SILVER (proteção para layouts antigos)
    qt_esperadas = [c for c in SCHEMA_SILVER.names if c.startswith("qt_")]
    for q in qt_esperadas:
        if q not in df.columns:
            df = df.withColumn(q, F.lit(None).cast(IntegerType()))

    qt_cols = [c for c in df.columns if c.startswith("qt_")]
    chave = [c for c in df.columns if c not in qt_cols]
    return df.groupBy(*chave).agg(*[F.sum(c).cast(IntegerType()).alias(c) for c in qt_cols])


def _derivar_spark(df: DataFrame) -> DataFrame:
    """Deriva as colunas analíticas usando Spark SQL, função de janela e DataFrame API.

    - **Spark SQL** (`spark.sql` sobre view temporária): deriva `tipo_eleicao`,
      `data_turno` e `mes_ano` usando `DATAS_TURNO` e `tipo_eleicao` de `src.limpeza`.
    - **Função de janela**: calcula `tem_2o_turno` por `(ano, cd_municipio)` via
      `max(nr_turno) over (partition by ano, cd_municipio)`.
    - **DataFrame API**: deriva `nm_regiao`, `exterior`, `faixa_etaria_agrupada`,
      `grupo_idade` e `voto_facultativo`.
    """
    view_nome = "_silver_derivacao_tmp"
    df.createOrReplaceTempView(view_nome)

    casos_tipo = "\n                ".join(
        f"WHEN ano = {ano} THEN '{tipo_eleicao(ano)}'" for ano in sorted(DATAS_TURNO)
    )
    casos_data = "\n                ".join(
        f"WHEN ano = {ano} AND nr_turno = {turno} THEN DATE '{dt.isoformat()}'"
        for ano, turnos in sorted(DATAS_TURNO.items())
        for turno, dt in sorted(turnos.items())
    )
    df = df.sparkSession.sql(
        f"""
        WITH datas AS (
            SELECT
                base.*,
                CASE
                    {casos_tipo}
                    WHEN ano % 4 = 2 THEN 'geral'
                    WHEN ano % 4 = 0 THEN 'municipal'
                    ELSE NULL
                END AS tipo_eleicao,
                CASE
                    {casos_data}
                    ELSE NULL
                END AS data_turno
            FROM {view_nome} AS base
        )
        SELECT
            datas.*,
            date_format(datas.data_turno, 'yyyy-MM') AS mes_ano
        FROM datas
        """
    )
    df.sparkSession.catalog.dropTempView(view_nome)

    # Função de janela: identifica se o município teve 2º turno no ano
    janela_mun = Window.partitionBy("ano", "cd_municipio")
    tem_2o_turno = F.coalesce(F.max(F.col("nr_turno")).over(janela_mun) == F.lit(2), F.lit(False))

    mapa_regiao = F.create_map(
        *[item for uf, regiao in REGIAO_UF.items() for item in (F.lit(uf), F.lit(regiao))]
    )
    idade = F.floor(F.col("cd_faixa_etaria") / F.lit(100))

    faixa_agrupada = (
        F.when(idade.isNull() | (idade <= 15) | (idade > 200), F.lit(None).cast(StringType()))
        .when(idade <= 17, F.lit(FAIXAS_AGRUPADAS[0]))
        .when(idade <= 24, F.lit(FAIXAS_AGRUPADAS[1]))
        .when(idade <= 34, F.lit(FAIXAS_AGRUPADAS[2]))
        .when(idade <= 44, F.lit(FAIXAS_AGRUPADAS[3]))
        .when(idade <= 59, F.lit(FAIXAS_AGRUPADAS[4]))
        .when(idade <= 69, F.lit(FAIXAS_AGRUPADAS[5]))
        .otherwise(F.lit(FAIXAS_AGRUPADAS[6]))
    )
    grupo_idade = (
        F.when(idade.isNull() | (idade <= 15) | (idade > 200), F.lit(None).cast(StringType()))
        .when(idade <= 17, F.lit(GRUPOS_IDADE[0]))
        .when(idade <= 69, F.lit(GRUPOS_IDADE[1]))
        .otherwise(F.lit(GRUPOS_IDADE[2]))
    )
    idade_fac = (idade <= 17) | (idade >= 70)
    analfabeto = F.col("cd_grau_escolaridade") == F.lit(ANALFABETO)

    return (
        df.withColumn("nm_regiao", mapa_regiao[F.col("sg_uf")])
        .withColumn("exterior", F.coalesce(F.col("sg_uf") == F.lit("ZZ"), F.lit(False)))
        .withColumn("tem_2o_turno", tem_2o_turno)
        .withColumn("faixa_etaria_agrupada", faixa_agrupada)
        .withColumn("grupo_idade", grupo_idade)
        .withColumn("voto_facultativo", idade_fac | analfabeto)
    )


def _marcar_inconsistentes_spark(df: DataFrame) -> DataFrame:
    """Marca linhas inconsistentes (aptos != comparecimento + abstenção) e perfil implausível."""
    idade = F.floor(F.col("cd_faixa_etaria") / F.lit(100))
    return df.withColumn(
        "inconsistente",
        F.coalesce(
            F.col("qt_aptos") != (F.col("qt_comparecimento") + F.col("qt_abstencao")),
            F.lit(False),
        ),
    ).withColumn(
        "perfil_implausivel",
        F.coalesce(
            (idade <= 17) & (F.col("cd_grau_escolaridade") == F.lit(SUPERIOR_COMPLETO)),
            F.lit(False),
        ),
    )


def _obter_tabela_ibge(ibge: dict[str, DataFrame], *chaves: str) -> DataFrame:
    for chave in chaves:
        if chave in ibge:
            return ibge[chave]
    raise KeyError(f"Tabela IBGE ausente; esperado uma das chaves {chaves}, encontrado {list(ibge)}")


def _integrar_ibge_spark(df: DataFrame, ibge: dict[str, DataFrame]) -> DataFrame:
    """Integra de-para TSE→IBGE (com `DEPARA_EXTRA`), população e PIB via broadcast join."""
    spark = df.sparkSession
    depara_raw = _obter_tabela_ibge(ibge, "depara", "depara_tse_ibge")
    pop_raw = _obter_tabela_ibge(ibge, "populacao", "populacao_municipios")
    pib_raw = _obter_tabela_ibge(ibge, "pib", "pib_municipios")

    depara_df = depara_raw.select(
        F.lpad(F.col("cd_municipio_tse").cast(StringType()), 5, "0").alias("cd_municipio"),
        F.col("cd_municipio_ibge").cast(StringType()).alias("cd_municipio_ibge"),
    )
    if DEPARA_EXTRA:
        extra_schema = StructType(
            [
                StructField("cd_municipio", StringType(), True),
                StructField("cd_municipio_ibge", StringType(), True),
            ]
        )
        extra_rows = [(str(k).zfill(5), str(v)) for k, v in DEPARA_EXTRA.items()]
        extra_df = spark.createDataFrame(extra_rows, schema=extra_schema)
        extra_novos = extra_df.join(depara_df.select("cd_municipio"), on="cd_municipio", how="left_anti")
        depara_df = depara_df.unionByName(extra_novos)

    pop_df = pop_raw.select(
        F.col("cd_municipio_ibge").cast(StringType()).alias("cd_municipio_ibge"),
        F.col("ano").cast(ShortType()).alias("ano"),
        F.col("populacao").cast(IntegerType()).alias("populacao"),
        F.col("fonte_populacao").cast(StringType()).alias("fonte_populacao"),
    )

    pib_mil_limpo = F.when(
        F.col("pib_mil_reais").isNull() | F.isnan(F.col("pib_mil_reais").cast(DoubleType())),
        F.lit(None).cast(DoubleType()),
    ).otherwise(F.col("pib_mil_reais").cast(DoubleType()))
    pib_pc_limpo = F.when(
        F.col("pib_per_capita").isNull() | F.isnan(F.col("pib_per_capita").cast(DoubleType())),
        F.lit(None).cast(DoubleType()),
    ).otherwise(F.col("pib_per_capita").cast(DoubleType()))

    pib_df = pib_raw.select(
        F.col("cd_municipio_ibge").cast(StringType()).alias("cd_municipio_ibge"),
        F.col("ano_eleicao").cast(ShortType()).alias("ano"),
        F.col("ano").cast(ShortType()).alias("ano_pib"),
        F.bround(pib_mil_limpo, 0).cast(LongType()).alias("pib_mil_reais"),
        pib_pc_limpo.alias("pib_per_capita"),
    )

    df = df.join(F.broadcast(depara_df), on="cd_municipio", how="left").withColumn(
        "cd_municipio_ibge",
        F.when(F.col("sg_uf") == F.lit("ZZ"), F.lit(None).cast(StringType())).otherwise(
            F.col("cd_municipio_ibge")
        ),
    )
    df = df.join(F.broadcast(pop_df), on=["cd_municipio_ibge", "ano"], how="left")
    df = df.join(F.broadcast(pib_df), on=["cd_municipio_ibge", "ano"], how="left")
    return df


def limpar(df_bronze: DataFrame, ibge: dict[str, DataFrame]) -> DataFrame:
    """Executa o pipeline completo da camada Silver em PySpark.

    Devolve exatamente as colunas de `src.limpeza.SCHEMA_SILVER` mais `ano` e `sg_uf`.
    """
    df = _padronizar_colunas_spark(df_bronze)
    df = _tratar_sentinelas_spark(df)
    df = _harmonizar_rotulos_spark(df)
    df = _tipar_spark(df)
    df = _remover_redundantes_e_agregar(df)
    df = _derivar_spark(df)
    df = _marcar_inconsistentes_spark(df)
    df = _integrar_ibge_spark(df, ibge)
    colunas_finais = list(SCHEMA_SILVER.names) + ["ano", "sg_uf"]
    return df.select(*colunas_finais)


def salvar_plano_execucao(df: DataFrame, caminho: Path = EXPLAIN_SILVER_PATH) -> Path:
    """Captura `df.explain(mode='formatted')` e grava em arquivo texto."""
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        df.explain(mode="formatted")
    caminho = Path(caminho)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    caminho.write_text(buffer.getvalue(), encoding="utf-8")
    return caminho


def construir_silver(
    spark: SparkSession,
    anos: list[int] = ANOS,
    destino: str = HDFS_SILVER_TSE,
    bronze_tse: str = HDFS_BRONZE_TSE,
    bronze_ibge: str = HDFS_BRONZE_IBGE,
    salvar_explain: Path | None = None,
) -> None:
    """Constrói a camada Silver do TSE em Parquet (zstd) particionada por `ano` e `sg_uf`.

    Justificativa da chave de partição `(ano, sg_uf)`:
    - Cardinalidade controlada: 7 eleições × ~28 UFs = 188 partições, evitando
      tanto o problema de arquivos minúsculos (ex.: particionar por município
      geraria >38 mil pastas) quanto partições grandes demais.
    - Alinhamento com os filtros mais comuns: as perguntas do projeto e a camada
      Gold filtram e comparam quase sempre por eleição (`ano`) e estado (`sg_uf`),
      permitindo partition pruning direto na leitura.
    - O `repartition("ano", "sg_uf")` antes da gravação garante um único escritor
      Parquet/zstd ativo por partição e 1 arquivo Parquet limpo por `(ano, sg_uf)`,
      mantendo o uso de memória off-heap dentro do limite dos executores YARN.
    """
    df_bronze = ler_bronze(spark, anos=anos, inferir=False, base=bronze_tse)
    ibge = ler_ibge(spark, base=bronze_ibge)
    df_silver = limpar(df_bronze, ibge).repartition("ano", "sg_uf")

    if salvar_explain is not None:
        salvar_plano_execucao(df_silver, salvar_explain)

    (
        df_silver.write.mode("overwrite")
        .option("compression", "zstd")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("ano", "sg_uf")
        .parquet(destino)
    )


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Constrói a camada Silver do TSE em PySpark")
    p.add_argument("--anos", type=int, nargs="+", default=ANOS)
    p.add_argument("--destino", default=HDFS_SILVER_TSE)
    p.add_argument("--explain", default=str(EXPLAIN_SILVER_PATH))
    p.add_argument("--master", default="yarn")
    p.add_argument("--executores", type=int, default=None)
    p.add_argument("--overhead", default=None, help="Override opcional de spark.executor.memoryOverhead")
    args = p.parse_args(argv)

    conf = {}
    if args.overhead:
        conf["spark.executor.memoryOverhead"] = args.overhead

    spark = criar_sessao(
        nome="silver-tse-pyspark",
        master=args.master,
        executores=args.executores,
        conf=conf,
    )
    try:
        t0 = time.perf_counter()
        construir_silver(
            spark,
            anos=args.anos,
            destino=args.destino,
            salvar_explain=Path(args.explain) if args.explain else None,
        )
        duracao = time.perf_counter() - t0
        app_id = spark.sparkContext.applicationId
        print(f"[Silver] concluída em {duracao:.1f} s (app_id={app_id}) -> {args.destino}", flush=True)

        por_ano = (
            spark.read.parquet(args.destino)
            .groupBy("ano")
            .agg(
                F.count("*").alias("linhas"),
                F.sum("qt_aptos").alias("qt_aptos"),
                F.sum("qt_comparecimento").alias("qt_comparecimento"),
                F.sum("qt_abstencao").alias("qt_abstencao"),
            )
            .orderBy("ano")
            .toPandas()
        )
        print(por_ano.to_string(index=False), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

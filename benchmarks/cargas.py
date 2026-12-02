"""Carga de referência do benchmark E1: a mesma computação em pandas, DuckDB e Spark.

CARGA_REFERENCIA: ler os CSVs da Bronze de uma fração → tipar `qt_*` → filtrar o 1º turno → somar aptos
e abstenção por ano × UF × faixa etária → gravar em Parquet. As três implementações devolvem o número de
linhas do resultado e gravam o mesmo conteúdo (`COLUNAS_SAIDA`). O pandas segue o estilo da Parte 1
(lê tudo como texto, concatena, tipa, agrega), por isso a fração 1,0 estoura a memória: é um achado.
"""
from __future__ import annotations

import random
from pathlib import Path

CARGA_REFERENCIA = (
    "ler a Bronze CSV da fração; tipar qt_aptos e qt_abstencao; filtrar nr_turno = 1; "
    "somar aptos e abstenção por ano × UF × faixa etária; gravar Parquet"
)
SEMENTE = 42
SEP = ";"
ENCODING = "latin-1"
COLUNAS_LIDAS = ["ANO_ELEICAO", "NR_TURNO", "SG_UF", "DS_FAIXA_ETARIA", "QT_APTOS", "QT_ABSTENCAO"]
COLUNAS_SAIDA = ["ano", "sg_uf", "faixa_etaria", "qt_aptos", "qt_abstencao"]
FRACOES = (0.1, 0.25, 0.5, 1.0)


def arquivos_da_fracao(fracao: float, raiz: Path | None = None, semente: int = SEMENTE) -> list[Path]:
    """Lista fixa de CSVs que somam `fracao` dos bytes da Bronze (embaralha com a semente e acumula).

    O embaralhamento é o mesmo para qualquer fração, então 0,1 ⊂ 0,25 ⊂ 0,5 ⊂ 1,0. A lista sai ordenada.
    """
    if raiz is None:
        from src.config import TSE_BRONZE

        raiz = TSE_BRONZE
    todos = sorted(Path(raiz).rglob("*.csv"))
    if fracao >= 1.0:
        return todos
    ordem = list(todos)
    random.Random(semente).shuffle(ordem)
    alvo = fracao * sum(p.stat().st_size for p in todos)
    escolhidos, acumulado = [], 0
    for p in ordem:
        if acumulado >= alvo:
            break
        escolhidos.append(p)
        acumulado += p.stat().st_size
    return sorted(escolhidos)


def carga_pandas(arquivos: list[Path], destino: Path) -> int:
    """Versão pandas: lê tudo como texto, concatena e agrega na memória. Devolve as linhas do resultado."""
    import pandas as pd

    pedacos = [
        pd.read_csv(a, sep=SEP, encoding=ENCODING, usecols=COLUNAS_LIDAS, dtype=str, keep_default_na=False)
        for a in arquivos
    ]
    df = pd.concat(pedacos, ignore_index=True)
    del pedacos
    for c in ("QT_APTOS", "QT_ABSTENCAO"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df[df["NR_TURNO"] == "1"]
    r = df.groupby(["ANO_ELEICAO", "SG_UF", "DS_FAIXA_ETARIA"], as_index=False, dropna=False)[
        ["QT_APTOS", "QT_ABSTENCAO"]
    ].sum()
    r.columns = COLUNAS_SAIDA
    r["ano"] = r["ano"].astype("int64")
    r["qt_aptos"] = r["qt_aptos"].astype("int64")
    r["qt_abstencao"] = r["qt_abstencao"].astype("int64")
    Path(destino).parent.mkdir(parents=True, exist_ok=True)
    r.to_parquet(destino, index=False)
    return len(r)


def carga_duckdb(arquivos: list[Path], destino: Path) -> int:
    """Versão DuckDB: uma consulta SQL sobre os CSVs, gravando o Parquet direto."""
    import duckdb

    lista = ", ".join("'" + Path(a).as_posix().replace("'", "''") + "'" for a in arquivos)
    Path(destino).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    try:
        con.execute(
            f"""
            copy (
              select cast(ANO_ELEICAO as bigint) as ano, SG_UF as sg_uf, DS_FAIXA_ETARIA as faixa_etaria,
                     coalesce(sum(try_cast(QT_APTOS as bigint)), 0) as qt_aptos,
                     coalesce(sum(try_cast(QT_ABSTENCAO as bigint)), 0) as qt_abstencao
              from read_csv([{lista}], delim='{SEP}', header = true, encoding = 'latin-1',
                            all_varchar = true, quote = '"')
              where NR_TURNO = '1'
              group by 1, 2, 3
            ) to '{Path(destino).as_posix()}' (format parquet)
            """
        )
        return con.execute(f"select count(*) from read_parquet('{Path(destino).as_posix()}')").fetchone()[0]
    finally:
        con.close()


def carga_spark(spark, caminhos: list[str], destino: str) -> int:
    """Versão Spark: schema explícito, só funções nativas, grava Parquet em `destino` (pasta)."""
    from pyspark.sql import functions as F

    from spark.esquemas import SCHEMA_BRONZE_TSE

    df = spark.read.csv(list(caminhos), sep=SEP, header=True, encoding="ISO-8859-1", schema=SCHEMA_BRONZE_TSE)
    r = (
        df.filter(F.col("NR_TURNO") == "1")
        .groupBy(
            F.col("ANO_ELEICAO").cast("long").alias("ano"),
            F.col("SG_UF").alias("sg_uf"),
            F.col("DS_FAIXA_ETARIA").alias("faixa_etaria"),
        )
        .agg(
            F.coalesce(F.sum(F.col("QT_APTOS").cast("long")), F.lit(0)).alias("qt_aptos"),
            F.coalesce(F.sum(F.col("QT_ABSTENCAO").cast("long")), F.lit(0)).alias("qt_abstencao"),
        )
    )
    r.write.mode("overwrite").parquet(destino)
    return spark.read.parquet(destino).count()

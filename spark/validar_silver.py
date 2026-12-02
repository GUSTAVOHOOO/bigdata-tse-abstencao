"""Validação da camada Silver em PySpark contra a referência pandas (`referencia_silver_pandas.csv`).

Compara, para cada partição `(ano, sg_uf)`, contagem de linhas e somas de
`qt_aptos`, `qt_comparecimento` e `qt_abstencao`, além de contabilizar nulos
por coluna de `SCHEMA_SILVER`. Grava o resultado em `reports/validacao_silver.csv`.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

if __package__ in (None, ""):  # execução direta: python /repo/spark/validar_silver.py
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from spark.sessao import criar_sessao
from spark.silver import HDFS_SILVER_TSE
from src.config import REPORTS
from src.limpeza import REFERENCIA_PATH, SCHEMA_SILVER

VALIDACAO_PATH = REPORTS / "validacao_silver.csv"
_METRICAS = ("linhas", "qt_aptos", "qt_comparecimento", "qt_abstencao")


def validar(
    spark: SparkSession,
    silver_path: str = HDFS_SILVER_TSE,
    referencia_path: Path = REFERENCIA_PATH,
    saida_path: Path | None = VALIDACAO_PATH,
) -> pd.DataFrame:
    """Valida a Silver PySpark por `(ano, sg_uf)` e contabiliza nulos por coluna."""
    df = spark.read.parquet(silver_path)

    colunas_nulos = [c for c in SCHEMA_SILVER.names if c in df.columns]
    aggs = [
        F.count("*").cast("bigint").alias("linhas_spark"),
        F.sum("qt_aptos").cast("bigint").alias("qt_aptos_spark"),
        F.sum("qt_comparecimento").cast("bigint").alias("qt_comparecimento_spark"),
        F.sum("qt_abstencao").cast("bigint").alias("qt_abstencao_spark"),
    ]
    for col in colunas_nulos:
        aggs.append(
            F.sum(F.when(F.col(col).isNull(), F.lit(1)).otherwise(F.lit(0)))
            .cast("bigint")
            .alias(f"nulos_{col}")
        )

    sp = (
        df.groupBy(F.col("ano").cast("int").alias("ano"), F.col("sg_uf").cast("string").alias("sg_uf"))
        .agg(*aggs)
        .toPandas()
    )

    ref = pd.read_csv(referencia_path)
    ref["ano"] = ref["ano"].astype(int)
    ref["sg_uf"] = ref["sg_uf"].astype(str)
    ref_ren = ref.rename(columns={m: f"{m}_ref" for m in _METRICAS})

    merged = sp.merge(ref_ren, on=["ano", "sg_uf"], how="outer")
    for m in _METRICAS:
        merged[f"diff_{m}"] = merged[f"{m}_spark"] - merged[f"{m}_ref"]

    merged["igual"] = True
    for m in _METRICAS:
        merged["igual"] &= (
            merged[f"{m}_spark"].notna()
            & merged[f"{m}_ref"].notna()
            & (merged[f"diff_{m}"] == 0)
        )

    colunas_metricas = []
    for m in _METRICAS:
        colunas_metricas.extend([f"{m}_spark", f"{m}_ref", f"diff_{m}"])
    colunas_nulos_saida = [f"nulos_{c}" for c in colunas_nulos]
    ordem = ["ano", "sg_uf", *colunas_metricas, "igual", *colunas_nulos_saida]

    resultado = merged[ordem].sort_values(["ano", "sg_uf"]).reset_index(drop=True)
    if saida_path is not None:
        saida_path = Path(saida_path)
        saida_path.parent.mkdir(parents=True, exist_ok=True)
        resultado.to_csv(saida_path, index=False, encoding="utf-8")
    return resultado


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Valida a Silver PySpark contra a referência pandas")
    p.add_argument("--silver", default=HDFS_SILVER_TSE)
    p.add_argument("--referencia", default=str(REFERENCIA_PATH))
    p.add_argument("--saida", default=str(VALIDACAO_PATH))
    p.add_argument("--master", default="yarn")
    args = p.parse_args(argv)

    spark = criar_sessao(nome="validar-silver-pyspark", master=args.master)
    try:
        res = validar(
            spark,
            silver_path=args.silver,
            referencia_path=Path(args.referencia),
            saida_path=Path(args.saida),
        )
        iguais = int(res["igual"].sum())
        total = len(res)
        print(f"Partições comparadas: {total} | Iguais à referência: {iguais}/{total}", flush=True)
        print(
            f"Totais Spark: linhas={int(res['linhas_spark'].sum()):,}, "
            f"aptos={int(res['qt_aptos_spark'].sum()):,}, "
            f"comparecimento={int(res['qt_comparecimento_spark'].sum()):,}, "
            f"abstenção={int(res['qt_abstencao_spark'].sum()):,}",
            flush=True,
        )
        divergentes = res[~res["igual"]]
        if len(divergentes):
            print("DIVERGÊNCIAS ENCONTRADAS:", flush=True)
            print(
                divergentes[
                    ["ano", "sg_uf", "diff_linhas", "diff_qt_aptos", "diff_qt_comparecimento", "diff_qt_abstencao"]
                ].to_string(index=False),
                flush=True,
            )
            sys.exit(1)

        cols_nulos = [c for c in res.columns if c.startswith("nulos_")]
        nulos_totais = res[cols_nulos].sum()
        com_nulos = nulos_totais[nulos_totais > 0]
        print("\nColunas com nulos (total 7 anos):", flush=True)
        for col, qtd in com_nulos.items():
            print(f"  {col.removeprefix('nulos_')}: {int(qtd):,}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

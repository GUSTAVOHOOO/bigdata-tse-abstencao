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
from src.limpeza import NAO_INFORMADO, REFERENCIA_PATH, SCHEMA_SILVER

VALIDACAO_PATH = REPORTS / "validacao_silver.csv"
VALIDACAO_NULOS_PATH = REPORTS / "validacao_nulos_silver.csv"
AUSENTES_PATH = REPORTS / "ausentes_antes_depois_7anos.csv"
_METRICAS = ("linhas", "qt_aptos", "qt_comparecimento", "qt_abstencao")


def _comparar_nulos(
    sp: pd.DataFrame,
    ausentes_path: Path,
) -> pd.DataFrame:
    """Compara % de ausentes/nulos por coluna da Silver Spark contra o pandas."""
    aus_ref = pd.read_csv(ausentes_path)
    aus_ref = aus_ref[aus_ref["pct_ausente_depois"].notna()].copy()

    total_linhas = int(sp["linhas_spark"].sum()) if len(sp) else 0
    registros = []
    for row in aus_ref.itertuples(index=False):
        col = str(row.coluna)
        pct_ref = round(float(row.pct_ausente_depois), 4)
        nulo_col = f"nulos_{col}"
        aus_col = f"ausentes_{col}"
        if nulo_col not in sp.columns:
            registros.append(
                {
                    "coluna": col,
                    "nulos_spark": pd.NA,
                    "ausentes_spark": pd.NA,
                    "total_linhas": total_linhas,
                    "pct_ausente_spark": pd.NA,
                    "pct_ausente_ref": pct_ref,
                    "diff_pct_ausente": pd.NA,
                    "nulos_igual": False,
                }
            )
            continue

        nulos_sp = int(sp[nulo_col].sum())
        ausentes_sp = int(sp[aus_col].sum()) if aus_col in sp.columns else nulos_sp
        pct_sp = round(100.0 * ausentes_sp / total_linhas, 4) if total_linhas > 0 else 0.0
        diff_pct = round(pct_sp - pct_ref, 4)
        registros.append(
            {
                "coluna": col,
                "nulos_spark": nulos_sp,
                "ausentes_spark": ausentes_sp,
                "total_linhas": total_linhas,
                "pct_ausente_spark": pct_sp,
                "pct_ausente_ref": pct_ref,
                "diff_pct_ausente": diff_pct,
                "nulos_igual": bool(pct_sp == pct_ref),
            }
        )
    return pd.DataFrame(registros)


def validar(
    spark: SparkSession,
    silver_path: str = HDFS_SILVER_TSE,
    referencia_path: Path = REFERENCIA_PATH,
    saida_path: Path | None = VALIDACAO_PATH,
    ausentes_path: Path | None = AUSENTES_PATH,
    saida_nulos_path: Path | None = None,
) -> pd.DataFrame:
    """Valida a Silver PySpark por `(ano, sg_uf)` e compara nulos/ausentes por coluna com o pandas."""
    df = spark.read.parquet(silver_path)

    colunas_nulos = [c for c in SCHEMA_SILVER.names if c in df.columns]
    colunas_particao = [c for c in ("ano", "sg_uf") if c in df.columns and c not in colunas_nulos]
    aggs = [
        F.count("*").cast("bigint").alias("linhas_spark"),
        F.sum("qt_aptos").cast("bigint").alias("qt_aptos_spark"),
        F.sum("qt_comparecimento").cast("bigint").alias("qt_comparecimento_spark"),
        F.sum("qt_abstencao").cast("bigint").alias("qt_abstencao_spark"),
    ]
    for col in [*colunas_nulos, *colunas_particao]:
        aggs.append(
            F.sum(F.when(F.col(col).isNull(), F.lit(1)).otherwise(F.lit(0)))
            .cast("bigint")
            .alias(f"nulos_{col}")
        )
        if col.startswith("ds_"):
            aggs.append(
                F.sum(
                    F.when(
                        F.col(col).isNull() | (F.col(col) == F.lit(NAO_INFORMADO)),
                        F.lit(1),
                    ).otherwise(F.lit(0))
                )
                .cast("bigint")
                .alias(f"ausentes_{col}")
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

    nulos_comp: pd.DataFrame | None = None
    if ausentes_path is not None:
        nulos_comp = _comparar_nulos(sp, Path(ausentes_path))
        div_cols = nulos_comp.loc[~nulos_comp["nulos_igual"], "coluna"].tolist()
        merged["nulos_igual"] = bool(nulos_comp["nulos_igual"].all())
        merged["nulos_divergentes"] = ", ".join(div_cols)

    colunas_metricas = []
    for m in _METRICAS:
        colunas_metricas.extend([f"{m}_spark", f"{m}_ref", f"diff_{m}"])
    colunas_nulos_saida = [f"nulos_{c}" for c in colunas_nulos]
    extras_nulos = ["nulos_igual", "nulos_divergentes"] if ausentes_path is not None else []
    ordem = ["ano", "sg_uf", *colunas_metricas, "igual", *extras_nulos, *colunas_nulos_saida]

    resultado = merged[ordem].sort_values(["ano", "sg_uf"]).reset_index(drop=True)
    if nulos_comp is not None:
        resultado.attrs["validacao_nulos"] = nulos_comp

    if saida_path is not None:
        saida_path = Path(saida_path)
        saida_path.parent.mkdir(parents=True, exist_ok=True)
        resultado.to_csv(saida_path, index=False, encoding="utf-8")
        if nulos_comp is not None:
            dest_nulos = (
                Path(saida_nulos_path)
                if saida_nulos_path is not None
                else (
                    VALIDACAO_NULOS_PATH
                    if saida_path == VALIDACAO_PATH
                    else saida_path.with_name(f"{saida_path.stem}_nulos{saida_path.suffix}")
                )
            )
            dest_nulos.parent.mkdir(parents=True, exist_ok=True)
            nulos_comp.to_csv(dest_nulos, index=False, encoding="utf-8")
    return resultado


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Valida a Silver PySpark contra a referência pandas")
    p.add_argument("--silver", default=HDFS_SILVER_TSE)
    p.add_argument("--referencia", default=str(REFERENCIA_PATH))
    p.add_argument("--ausentes", default=str(AUSENTES_PATH))
    p.add_argument("--saida", default=str(VALIDACAO_PATH))
    p.add_argument("--saida-nulos", default=str(VALIDACAO_NULOS_PATH))
    p.add_argument("--master", default="yarn")
    args = p.parse_args(argv)

    spark = criar_sessao(nome="validar-silver-pyspark", master=args.master)
    try:
        res = validar(
            spark,
            silver_path=args.silver,
            referencia_path=Path(args.referencia),
            saida_path=Path(args.saida),
            ausentes_path=Path(args.ausentes),
            saida_nulos_path=Path(args.saida_nulos),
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
        nulos_comp = res.attrs.get("validacao_nulos")
        nulos_ok = True
        if nulos_comp is not None:
            nulos_iguais = int(nulos_comp["nulos_igual"].sum())
            nulos_total = len(nulos_comp)
            nulos_ok = nulos_iguais == nulos_total
            print(
                f"Colunas com nulos/ausentes iguais ao pandas: {nulos_iguais}/{nulos_total}",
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
        if not nulos_ok and nulos_comp is not None:
            print("DIVERGÊNCIAS DE NULOS/AUSENTES ENCONTRADAS:", flush=True)
            print(nulos_comp[~nulos_comp["nulos_igual"]].to_string(index=False), flush=True)

        if len(divergentes) or not nulos_ok:
            sys.exit(1)

        cols_nulos = [c for c in res.columns if c.startswith("nulos_") and c not in ("nulos_igual", "nulos_divergentes")]
        nulos_totais = res[cols_nulos].sum()
        com_nulos = nulos_totais[nulos_totais > 0]
        print("\nColunas com nulos (total 7 anos):", flush=True)
        for col, qtd in com_nulos.items():
            print(f"  {col.removeprefix('nulos_')}: {int(qtd):,}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

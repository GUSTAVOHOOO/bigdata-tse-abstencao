"""Confere a Gold do cluster com a gold da Parte 1 (pandas/DuckDB, `data/gold/*.parquet`), 2018–2024.

1. `agg_uf_eleicao_turno` (1º turno, sem o exterior) × `uf_ano.parquet`: aptos, abstenções e taxa por UF.
2. `agg_municipio_eleicao_turno` (1º turno) × `municipio_ano.parquet`: `outlier_iqr` e
   `abstencoes_por_100k_hab` município a município.

Execução (dentro do container, depois de `warehouse/gold.py`):
    docker compose exec -T jupyter python /repo/warehouse/validar_gold.py
Grava `reports/validacao_gold.csv` e imprime o veredito.
"""
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pandas as pd

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import ANOS_ETAPA1, GOLD, REPORTS
from spark.sessao import criar_sessao


def comparar_uf(spark, banco: str = "dw") -> pd.DataFrame:
    gold = spark.sql(
        f"""SELECT ano, sg_uf, qt_aptos, qt_abstencao, taxa_abstencao
            FROM {banco}.agg_uf_eleicao_turno
            WHERE nr_turno = 1 AND exterior = FALSE AND ano IN ({", ".join(map(str, ANOS_ETAPA1))})"""
    ).toPandas()
    ref = pd.read_parquet(GOLD / "uf_ano.parquet")[["ano", "sg_uf", "qt_aptos", "qt_abstencao", "taxa_abstencao"]]
    j = ref.merge(gold, on=["ano", "sg_uf"], how="outer", suffixes=("_p1", "_gold"), indicator=True)
    por_ano = []
    for ano, g in j.groupby("ano"):
        por_ano.append(
            {
                "teste": "abstencoes_1o_turno_por_ano",
                "ano": int(ano),
                "linhas_p1": int(g["qt_abstencao_p1"].notna().sum()),
                "linhas_gold": int(g["qt_abstencao_gold"].notna().sum()),
                "soma_p1": int(g["qt_abstencao_p1"].sum()),
                "soma_gold": int(g["qt_abstencao_gold"].sum()),
                "divergencias": int(
                    (g["_merge"] != "both").sum()
                    + (g["qt_abstencao_p1"] != g["qt_abstencao_gold"]).sum()
                    + (g["qt_aptos_p1"] != g["qt_aptos_gold"]).sum()
                    + (~np.isclose(g["taxa_abstencao_p1"], g["taxa_abstencao_gold"], rtol=0, atol=1e-12)).sum()
                ),
            }
        )
    return pd.DataFrame(por_ano)


def comparar_municipio(spark, banco: str = "dw") -> pd.DataFrame:
    gold = spark.sql(
        f"""SELECT ano, sg_uf, cd_municipio_tse AS cd_municipio, abstencoes_por_100k_hab, outlier_iqr
            FROM {banco}.agg_municipio_eleicao_turno
            WHERE nr_turno = 1 AND ano IN ({", ".join(map(str, ANOS_ETAPA1))})"""
    ).toPandas()
    ref = pd.read_parquet(GOLD / "municipio_ano.parquet")[
        ["ano", "sg_uf", "cd_municipio", "abstencoes_por_100k_hab", "outlier_iqr"]
    ]
    j = ref.merge(gold, on=["ano", "sg_uf", "cd_municipio"], how="outer", suffixes=("_p1", "_gold"), indicator=True)
    linhas = []
    for ano, g in j.groupby("ano"):
        a, b = g["abstencoes_por_100k_hab_p1"].astype(float), g["abstencoes_por_100k_hab_gold"].astype(float)
        iguais_100k = (a.isna() & b.isna()) | np.isclose(a, b, rtol=1e-12, atol=0, equal_nan=False)
        oa, ob = g["outlier_iqr_p1"], g["outlier_iqr_gold"]
        iguais_out = (oa.isna() & ob.isna()) | (oa.notna() & ob.notna() & (oa.astype("boolean") == ob.astype("boolean")))
        linhas.append(
            {
                "teste": "outlier_e_100k_municipio",
                "ano": int(ano),
                "linhas_p1": int(g["_merge"].isin(["both", "left_only"]).sum()),
                "linhas_gold": int(g["_merge"].isin(["both", "right_only"]).sum()),
                "soma_p1": int(oa.fillna(False).astype(bool).sum()),
                "soma_gold": int(ob.fillna(False).astype(bool).sum()),
                "divergencias": int((g["_merge"] != "both").sum() + (~iguais_100k).sum() + (~iguais_out).sum()),
            }
        )
    return pd.DataFrame(linhas)


def main() -> None:
    spark = criar_sessao("validar-gold", master="yarn")
    try:
        resultado = pd.concat([comparar_uf(spark), comparar_municipio(spark)], ignore_index=True)
    finally:
        spark.stop()
    caminho = REPORTS / "validacao_gold.csv"
    resultado.to_csv(caminho, index=False)
    print(resultado.to_string(index=False))
    print(f"\n[validação] divergências totais: {int(resultado['divergencias'].sum())} -> "
          f"{'IGUAL' if resultado['divergencias'].sum() == 0 else 'DIFERENTE'} ({caminho})")


if __name__ == "__main__":
    main()

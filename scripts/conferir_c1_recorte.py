"""Conferência rápida da C1 sobre o recorte: Spark (dw.fato_recorte) × Supabase (dw.fato_recorte).

Dois passos, porque o Spark roda no contêiner e o Postgres, no host:
    docker compose exec -T jupyter python /repo/scripts/conferir_c1_recorte.py --spark
    .venv/Scripts/python.exe scripts/conferir_c1_recorte.py --comparar
O primeiro grava `data/gold/servico/c1_spark.csv`; o segundo roda a C1 no Supabase e compara
(`qt_*` exatas, taxa até 1e-9). Também mostra o erro da taxa da amostra contra `agg_uf_eleicao_turno`
(a Gold completa). A validação completa Spark × Supabase × Mongo é da Task 8.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
SAIDA = RAIZ / "data" / "gold" / "servico" / "c1_spark.csv"


def rodar_spark() -> None:
    sys.path.insert(0, str(RAIZ))
    from spark.sessao import criar_sessao
    from warehouse.consultas import executar

    spark = criar_sessao("conferir-c1-recorte")
    try:
        executar(spark, fato="dw.fato_recorte")["C1"].convert_dtypes().to_csv(SAIDA, index=False)
        print(f"C1 do Spark gravada em {SAIDA.name}")
    finally:
        spark.stop()


def comparar() -> None:
    import pandas as pd
    import psycopg
    import os
    from dotenv import load_dotenv

    sys.path.insert(0, str(RAIZ))
    from supabase.consultas import carregar

    load_dotenv(RAIZ / ".env")
    spark = pd.read_csv(SAIDA)
    with psycopg.connect(os.environ["SUPABASE_DB_URL"], autocommit=True) as c:
        cur = c.execute(carregar()["C1"])
        pg = pd.DataFrame(cur.fetchall(), columns=[x.name for x in cur.description])
        gold = pd.DataFrame(
            c.execute(
                """select ano, nr_turno, qt_aptos, qt_abstencao, taxa_abstencao
                   from dw.agg_uf_eleicao_turno where not exterior and sg_uf <> 'NÃO INFORMADO'"""
            ).fetchall(),
            columns=["ano", "nr_turno", "qt_aptos", "qt_abstencao", "taxa_abstencao"],
        )
    pg = pg.astype({"taxa_abstencao": "float64", "qt_aptos": "int64", "qt_abstencao": "int64"})
    j = spark.merge(pg, on=["ano", "nr_turno"], suffixes=("_spark", "_pg"))
    print(f"linhas: Spark {len(spark)}, Supabase {len(pg)}, juntas {len(j)}")
    dif_qt = int((j["qt_aptos_spark"] - j["qt_aptos_pg"]).abs().sum() + (j["qt_abstencao_spark"] - j["qt_abstencao_pg"]).abs().sum())
    dif_taxa = float((j["taxa_abstencao_spark"] - j["taxa_abstencao_pg"]).abs().max())
    print(f"diferença total nas somas (aptos + abstenção): {dif_qt}")
    print(f"maior diferença na taxa (Spark × Supabase): {dif_taxa:.3e}")
    print("C1 igual até 1e-9:", len(spark) == len(pg) == len(j) and dif_qt == 0 and dif_taxa <= 1e-9)

    g = gold.groupby(["ano", "nr_turno"], as_index=False)[["qt_aptos", "qt_abstencao"]].sum()
    g["taxa_gold"] = g["qt_abstencao"].astype("float64") / g["qt_aptos"].astype("float64")
    e = pg.merge(g[["ano", "nr_turno", "taxa_gold"]], on=["ano", "nr_turno"])
    e["erro_pp"] = (e["taxa_abstencao"] - e["taxa_gold"]) * 100
    print("\nTaxa da amostra × Gold completa (sem exterior), em pontos percentuais:")
    print(e[["ano", "nr_turno", "taxa_abstencao", "taxa_gold", "erro_pp"]].round(5).to_string(index=False))
    print(f"erro absoluto: médio {e['erro_pp'].abs().mean():.4f} pp, máximo {e['erro_pp'].abs().max():.4f} pp")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--spark", action="store_true")
    p.add_argument("--comparar", action="store_true")
    a = p.parse_args()
    if a.spark:
        rodar_spark()
    if a.comparar:
        comparar()

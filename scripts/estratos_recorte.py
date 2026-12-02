"""Resumo das frações do recorte por estrato eleição × turno × UF (usa dw.fato_comparecimento e dw.fato_recorte).

    docker compose exec -T jupyter python /repo/scripts/estratos_recorte.py
Grava `reports/recorte_estratos.csv` (um estrato por linha) e imprime o mínimo, a mediana e o máximo.
"""
from __future__ import annotations

import sys
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RAIZ))

from pyspark.sql import functions as F

from spark.sessao import criar_sessao


def main() -> None:
    spark = criar_sessao("estratos-recorte")
    try:
        local = spark.table("dw.dim_local").select("sk_local", "sg_uf")
        tempo = spark.table("dw.dim_tempo").select("sk_tempo", "ano", "nr_turno")

        def contar(tabela: str, nome: str):
            return (
                spark.table(tabela).groupBy("sk_tempo", "sk_local").count()
                .join(local, "sk_local").join(tempo, "sk_tempo")
                .groupBy("ano", "nr_turno", "sg_uf").agg(F.sum("count").alias(nome))
            )

        df = (
            contar("dw.fato_comparecimento", "linhas_gold")
            .join(contar("dw.fato_recorte", "linhas_recorte"), ["ano", "nr_turno", "sg_uf"], "left")
            .na.fill(0, ["linhas_recorte"])
            .withColumn("fracao", F.col("linhas_recorte") / F.col("linhas_gold"))
            .orderBy("ano", "nr_turno", "sg_uf")
            .toPandas()
        )
        df.to_csv(RAIZ / "reports" / "recorte_estratos.csv", index=False)
        print("estratos:", len(df))
        for rotulo, parte in (("todos", df), ("com 2.000 ou mais linhas", df[df["linhas_gold"] >= 2000]), ("com menos de 2.000", df[df["linhas_gold"] < 2000])):
            if len(parte):
                print(f"{rotulo}: n={len(parte)} min={parte['fracao'].min():.4f} mediana={parte['fracao'].median():.4f} max={parte['fracao'].max():.4f}")
        print("estratos sem nenhuma linha na amostra:", int((df["linhas_recorte"] == 0).sum()))
        pequenos = df.sort_values("linhas_gold").head(5)[["ano", "nr_turno", "sg_uf", "linhas_gold", "linhas_recorte", "fracao"]]
        print(pequenos.to_string(index=False))
        grandes = df[df["linhas_gold"] >= 2000]
        print("mín/máx entre os grandes:")
        print(grandes.sort_values("fracao").iloc[[0, -1]][["ano", "nr_turno", "sg_uf", "linhas_gold", "linhas_recorte", "fracao"]].to_string(index=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

"""Confere os pipelines do MongoDB (C1 a C10) contra as consultas do Supabase, sobre a mesma amostra.

É uma conferência rápida da Task 7 (a validação completa entre Spark, Supabase e Mongo é da Task 8):
junta os dois resultados pelas colunas-chave e compara as demais, com tolerância de 1e-9.

Uso: .venv/Scripts/python.exe scripts/conferir_mongo_supabase.py [C1 C7 ...]
Nenhuma credencial é impressa.
"""
from __future__ import annotations

import os
import sys

import pandas as pd
import psycopg
from dotenv import load_dotenv

from mongodb.carga import conectar
from mongodb.pipelines import COLUNAS, PIPELINES, executar
from supabase.consultas import carregar

# Colunas que identificam a linha em cada consulta (o resto é medida).
CHAVES = {
    "C1": ["ano", "nr_turno"],
    "C2": ["tipo_eleicao", "ano"],
    "C3": ["ano", "faixa_etaria_agrupada"],
    "C4": ["ano", "ds_grau_escolaridade"],
    "C5": ["ano", "nr_turno", "sg_uf"],
    "C6": ["ano", "nr_turno", "nm_regiao"],
    "C7": ["criterio", "ano", "nr_turno", "quintil"],
    "C8": ["ano", "nr_turno", "posicao"],
    "C9": ["ano", "sg_uf"],
    "C10": ["tipo_eleicao", "sg_uf", "ano"],
}


def comparar(nome: str, mongo: pd.DataFrame, pg: pd.DataFrame, tol: float = 1e-9) -> dict:
    chave = CHAVES[nome]
    m = mongo.astype({c: "float64" for c in mongo.columns if mongo[c].dtype.kind in "iuf"})
    p = pg.astype({c: "float64" for c in pg.columns if pg[c].dtype.kind in "iuf" or pg[c].map(type).eq(__import__("decimal").Decimal).any()})
    j = m.merge(p, on=chave, how="outer", suffixes=("_m", "_p"), indicator=True)
    so_um_lado = int((j["_merge"] != "both").sum())
    ambos = j[j["_merge"] == "both"]
    maior = 0.0
    divergentes = 0
    for c in [c for c in COLUNAS[nome] if c not in chave]:
        a, b = ambos[f"{c}_m"], ambos[f"{c}_p"]
        if a.dtype.kind == "f" or b.dtype.kind == "f":
            a, b = pd.to_numeric(a), pd.to_numeric(b)
            nulos = a.isna() != b.isna()
            dif = (a - b).abs().fillna(0)
            divergentes += int((nulos | (dif > tol)).sum())
            maior = max(maior, float(dif.max()) if len(dif) else 0.0)
        else:
            divergentes += int((a.fillna("∅").astype(str) != b.fillna("∅").astype(str)).sum())
    return {
        "mongo": len(mongo),
        "supabase": len(pg),
        "so_em_um_lado": so_um_lado,
        "colunas_divergentes": divergentes,
        "maior_diferenca": maior,
        "iguais": so_um_lado == 0 and divergentes == 0 and len(mongo) == len(pg),
    }


def main() -> None:
    nomes = sys.argv[1:] or list(PIPELINES)
    load_dotenv()
    cliente, db = conectar()
    sqls = carregar()
    with psycopg.connect(os.environ["SUPABASE_DB_URL"], autocommit=True) as conn:
        for nome in nomes:
            cur = conn.execute(sqls[nome])
            pg = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
            mongo = executar(db, nome)
            r = comparar(nome, mongo, pg)
            print(f"{nome}: " + ", ".join(f"{k}={v}" for k, v in r.items()), flush=True)
    cliente.close()


if __name__ == "__main__":
    main()

"""Piloto de tamanho do MongoDB Atlas M0 (Task 6, Step 5): quanto ocupa cada documento da fato.

Monta 10.000 documentos da fato EXATAMENTE no formato da carga do Mongo (Task 7), mede o BSON cru com
`bson.encode` e insere os mesmos documentos numa coleção de rascunho `_piloto` com os três índices.
O M0 conta o tamanho comprimido do WiredTiger, então a medida usada é `collStats`: `storageSize` +
`totalIndexSize`. A coleção é apagada no fim. Também estima as coleções auxiliares (`municipios` e as
três agregadas) pelo BSON cru vezes a razão armazenado/cru medida na fato.

Uso: .venv/Scripts/python.exe scripts/piloto_tamanho_mongo.py [--pasta data/gold/servico] [--n 10000]
Saída: JSON com os números (nenhuma credencial é impressa).
"""
from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

import bson
import pandas as pd
from dotenv import load_dotenv
from pymongo import MongoClient

INDICES = [("tempo.ano", "local.uf"), ("tempo.ano", "perfil.faixa"), ("tempo.ano", "tempo.turno")]


def _limpar(v):
    return None if pd.isna(v) else v


def documentos_fato(pasta: Path, n: int, semente: int = 7) -> list[dict]:
    """`n` linhas sorteadas da fato exportada, no formato de documento da Task 7 (sem `_id`)."""
    fato = pd.read_parquet(pasta / "fato_recorte.parquet").sample(n=n, random_state=semente)
    tempo = pd.read_parquet(pasta / "dim_tempo.parquet")
    local = pd.read_parquet(pasta / "dim_local.parquet")
    faixa = pd.read_parquet(pasta / "dim_faixa_etaria.parquet")
    escol = pd.read_parquet(pasta / "dim_escolaridade.parquet")
    perfil = pd.read_parquet(pasta / "dim_perfil_demografico.parquet")
    f = (
        fato.merge(tempo, on="sk_tempo", suffixes=("", "_t"))
        .merge(local, on="sk_local")
        .merge(faixa, on="sk_faixa_etaria")
        .merge(escol, on="sk_escolaridade")
        .merge(perfil, on="sk_perfil")
    )
    docs = []
    for r in f.itertuples(index=False):
        docs.append(
            {
                "tempo": {
                    "ano": int(r.ano),
                    "turno": int(r.nr_turno),
                    "tipo": r.tipo_eleicao,
                    "data": pd.Timestamp(r.data_turno).to_pydatetime() if pd.notna(r.data_turno) else None,
                },
                "local": {
                    "cod_tse": r.cd_municipio_tse,
                    "cod_ibge": _limpar(r.cd_municipio_ibge),
                    "municipio": r.nm_municipio,
                    "uf": r.sg_uf,
                    "regiao": r.nm_regiao,
                    "exterior": bool(r.exterior),
                    "zona": int(r.nr_zona),
                },
                "perfil": {
                    "faixa": r.ds_faixa_etaria,
                    "faixa_agrupada": r.faixa_etaria_agrupada,
                    "grupo_idade": r.grupo_idade,
                    "escolaridade": r.ds_grau_escolaridade,
                    "genero": r.ds_genero,
                    "estado_civil": r.ds_estado_civil,
                    "facultativo": _limpar(r.voto_facultativo),
                },
                "qt": {
                    "aptos": int(r.qt_aptos),
                    "comparecimento": int(r.qt_comparecimento),
                    "abstencao": int(r.qt_abstencao),
                    "comparec_facultativo": int(r.qt_comparec_facultativo),
                    "abst_facultativo": int(r.qt_abst_facultativo),
                },
                "flags": {
                    "tem_2o_turno": _limpar(r.tem_2o_turno),
                    "inconsistente": _limpar(r.inconsistente),
                    "perfil_implausivel": _limpar(r.perfil_implausivel),
                },
            }
        )
    return docs


def bson_cru(docs: list[dict]) -> int:
    return sum(len(bson.encode(d)) for d in docs)


def linha_para_doc(r: pd.Series) -> dict:
    return {k: (None if pd.isna(v) else (v.item() if hasattr(v, "item") else v)) for k, v in r.items()}


def estimar_auxiliares(pasta: Path) -> dict[str, dict[str, float]]:
    """BSON cru das coleções auxiliares: `municipios` (um doc por município, com o IBGE por ano) e as agregadas."""
    local = pd.read_parquet(pasta / "dim_local.parquet")
    ibge = pd.read_parquet(pasta / "ibge_municipio_ano.parquet")
    por_local = {sk: g.drop(columns="sk_local") for sk, g in ibge.groupby("sk_local")}
    municipios = []
    for r in local.itertuples(index=False):
        doc = {k: (None if pd.isna(v) else v) for k, v in r._asdict().items()}
        anos = por_local.get(r.sk_local)
        doc["ibge"] = [linha_para_doc(x) for _, x in anos.iterrows()] if anos is not None else []
        municipios.append(doc)
    saida = {"municipios": {"docs": len(municipios), "bson_bytes": bson_cru(municipios)}}
    for nome in ("agg_uf_eleicao_turno", "agg_municipio_eleicao_turno", "agg_perfil_eleicao"):
        df = pd.read_parquet(pasta / f"{nome}.parquet")
        docs = [linha_para_doc(r) for _, r in df.iterrows()]
        saida[nome] = {"docs": len(docs), "bson_bytes": bson_cru(docs)}
    return saida


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--pasta", default="data/gold/servico")
    p.add_argument("--n", type=int, default=10_000)
    p.add_argument(
        "--indices",
        choices=("antes", "depois"),
        default="antes",
        help="criar os índices antes (como no piloto padrão) ou depois da inserção dos documentos",
    )
    args = p.parse_args()
    pasta = Path(args.pasta)
    load_dotenv()

    docs = documentos_fato(pasta, args.n)
    cru = bson_cru(docs)
    cliente = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=20000)
    col = cliente[os.environ["MONGODB_DB"]]["_piloto"]
    col.drop()
    try:
        def criar_indices() -> None:
            for chaves in INDICES:
                col.create_index([(c, 1) for c in chaves])

        if args.indices == "antes":
            criar_indices()
        for i in range(0, len(docs), 5_000):  # lotes pequenos: o M0 derruba conexões com cargas grandes
            col.insert_many(docs[i : i + 5_000])
        if args.indices == "depois":
            criar_indices()
        time.sleep(70)  # o WiredTiger só fecha o checkpoint (e o storageSize) a cada ~60 s
        st = cliente[os.environ["MONGODB_DB"]].command("collStats", "_piloto")
        resultado = {
            "documentos": len(docs),
            "indices_criados": args.indices,
            "bson_cru_total": cru,
            "bson_cru_por_doc": cru / len(docs),
            "storageSize": st["storageSize"],
            "totalIndexSize": st["totalIndexSize"],
            "indices_por_nome": st.get("indexSizes", {}),
            "avgObjSize": st.get("avgObjSize"),
            "size": st.get("size"),
            "armazenado_por_doc": (st["storageSize"] + st["totalIndexSize"]) / len(docs),
            "dados_por_doc": st["storageSize"] / len(docs),
            "indices_por_doc": st["totalIndexSize"] / len(docs),
            "razao_armazenado_sobre_cru": st["storageSize"] / cru,
        }
    finally:
        col.drop()
        cliente.close()
    resultado["auxiliares_bson_cru"] = estimar_auxiliares(pasta)
    print(json.dumps(resultado, indent=2, ensure_ascii=False, default=str))


if __name__ == "__main__":
    main()

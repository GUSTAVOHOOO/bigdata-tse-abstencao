"""Carga do recorte e da Gold no MongoDB Atlas (banco `dw_abstencao`).

Lê os Parquets de `data/gold/servico/` (os mesmos que foram para o Supabase) e grava cinco coleções:
`fato_celulas` (um documento por linha da fato, com as dimensões embutidas), `municipios` (`_id` =
código IBGE, com o IBGE por ano) e as três agregadas. A carga é idempotente: apaga e recria cada
coleção, insere em lotes (`insert_many(ordered=False)`) e só DEPOIS cria os índices, que ficam bem
menores assim (com os índices criados antes, o piloto da Task 6 estimava 317 bytes por documento, contra 220 com eles depois).

Credenciais: `MONGODB_URI` (usuário `etl_carga`) e `MONGODB_DB` vêm do `.env`; nada disso é impresso.

Uso: .venv/Scripts/python.exe -m mongodb.carga
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.errors import AutoReconnect, BulkWriteError

from mongodb.documentos import documentos_agregada, documentos_municipios, fato_para_documentos

AQUI = Path(__file__).resolve().parent
RAIZ = AQUI.parent
DIMENSOES = ["dim_tempo", "dim_local", "dim_faixa_etaria", "dim_escolaridade", "dim_perfil_demografico"]
AGREGADAS = ["agg_uf_eleicao_turno", "agg_municipio_eleicao_turno", "agg_perfil_eleicao"]
COLECOES = ["fato_celulas", "municipios", *AGREGADAS]
LIMITE_MB = 400  # meta do projeto: dataSize + indexSize (o tamanho sem compressão, que é o que o M0 conta)
COTA_M0_MB = 512  # cota do M0: bloqueia a escrita ao chegar a ~512 MB de dataSize + indexSize
PEDACO_FATO = 100_000  # linhas da fato lidas do Parquet por vez (a conversão em documentos é por pedaço)

# Índices por coleção: os da fato são os da Task 7; os das agregadas seguem os filtros do painel.
INDICES: dict[str, list[list[tuple[str, int]]]] = {
    "fato_celulas": [
        [("tempo.ano", 1), ("local.uf", 1)],
        [("tempo.ano", 1), ("perfil.faixa", 1)],
        [("tempo.ano", 1), ("tempo.turno", 1)],
    ],
    "municipios": [[("uf", 1)]],
    "agg_uf_eleicao_turno": [[("ano", 1), ("nr_turno", 1), ("sg_uf", 1)]],
    "agg_municipio_eleicao_turno": [[("ano", 1), ("nr_turno", 1), ("sg_uf", 1)]],
    "agg_perfil_eleicao": [[("ano", 1), ("nr_turno", 1), ("faixa_etaria_agrupada", 1)]],
}


def conectar(uri: str | None = None, nome_db: str | None = None):
    """`(cliente, db)` com as credenciais do `.env` (usuário de carga)."""
    load_dotenv(RAIZ / ".env")
    cliente = MongoClient(uri or os.environ["MONGODB_URI"], serverSelectionTimeoutMS=30000)
    return cliente, cliente[nome_db or os.environ["MONGODB_DB"]]


def _inserir_lote(col, lote: list[dict], tentativas: int = 5) -> None:
    """`insert_many` desordenado, com nova tentativa se o M0 derrubar a conexão.

    O pymongo põe o `_id` nos documentos antes de enviar, então repetir o lote não duplica: os que já
    entraram dão erro de chave duplicada (código 11000), que é ignorado.
    """
    for tentativa in range(tentativas):
        try:
            col.insert_many(lote, ordered=False)
            return
        except BulkWriteError as e:
            if all(x.get("code") == 11000 for x in e.details.get("writeErrors", [])):
                return
            raise
        except AutoReconnect:
            if tentativa == tentativas - 1:
                raise
            time.sleep(2 * (tentativa + 1))


def _inserir(col, documentos, lote: int) -> int:
    """Insere o iterador de documentos em lotes de `lote`; devolve quantos foram enviados."""
    corrente: list[dict] = []
    total = 0
    for doc in documentos:
        corrente.append(doc)
        if len(corrente) >= lote:
            _inserir_lote(col, corrente)
            total += len(corrente)
            corrente = []
    if corrente:
        _inserir_lote(col, corrente)
        total += len(corrente)
    return total


def _fato_em_pedacos(pasta: Path, dims: dict[str, pd.DataFrame], lote: int):
    for pedaco in pq.ParquetFile(pasta / "fato_recorte.parquet").iter_batches(batch_size=PEDACO_FATO):
        yield from fato_para_documentos(pedaco.to_pandas(), dims)


def carregar(
    lote: int = 5000,
    pasta: Path = Path("data/gold/servico"),
    db=None,
) -> dict[str, float]:
    """Recria as cinco coleções e devolve os segundos de cada uma.

    As chaves são as coleções (inserção) e `indices:<coleção>` (criação dos índices, depois da inserção).
    Confere que cada coleção ficou com as linhas do Parquet.
    """
    pasta = Path(pasta)
    if not pasta.is_absolute() and not pasta.exists():
        pasta = RAIZ / pasta
    arquivos = [*DIMENSOES, "ibge_municipio_ano", "fato_recorte", *AGREGADAS]
    faltam = [a for a in arquivos if not (pasta / f"{a}.parquet").exists()]
    if faltam:
        raise FileNotFoundError(f"Parquets ausentes em {pasta}: {faltam}")

    cliente = None
    if db is None:
        cliente, db = conectar()
    dims = {d: pd.read_parquet(pasta / f"{d}.parquet") for d in DIMENSOES}
    ibge = pd.read_parquet(pasta / "ibge_municipio_ano.parquet")

    origens = {
        "fato_celulas": ("fato_recorte", lambda: _fato_em_pedacos(pasta, dims, lote)),
        "municipios": ("dim_local", lambda: documentos_municipios(dims["dim_local"], ibge)),
        **{
            a: (a, (lambda a=a: documentos_agregada(pd.read_parquet(pasta / f"{a}.parquet"))))
            for a in AGREGADAS
        },
    }
    tempos: dict[str, float] = {}
    try:
        for nome in COLECOES:
            t = time.perf_counter()
            db[nome].drop()
            _, fabrica = origens[nome]
            enviados = _inserir(db[nome], fabrica(), lote)
            tempos[nome] = time.perf_counter() - t
            print(f"[carga] {nome}: {enviados:,} documentos em {tempos[nome]:.1f} s", flush=True)
        for nome in COLECOES:
            t = time.perf_counter()
            for chaves in INDICES[nome]:
                db[nome].create_index(chaves)
            tempos[f"indices:{nome}"] = time.perf_counter() - t
            print(f"[carga] índices de {nome}: {tempos[f'indices:{nome}']:.1f} s", flush=True)
        for nome in COLECOES:
            esperado = _linhas_esperadas(pasta, nome, dims)
            no_banco = db[nome].count_documents({})
            if esperado != no_banco:
                raise RuntimeError(f"{nome}: esperado {esperado}, no banco {no_banco}")
    finally:
        if cliente is not None:
            cliente.close()
    return tempos


def _linhas_esperadas(pasta: Path, colecao: str, dims: dict[str, pd.DataFrame]) -> int:
    if colecao == "fato_celulas":
        return pq.ParquetFile(pasta / "fato_recorte.parquet").metadata.num_rows
    if colecao == "municipios":
        return int(dims["dim_local"]["cd_municipio_ibge"].notna().sum())
    return pq.ParquetFile(pasta / f"{colecao}.parquet").metadata.num_rows


def medir_tamanho(db, tempos: dict[str, float] | None = None, espera: int = 75) -> dict:
    """`dbStats` e `collStats` de cada coleção. Espera o checkpoint do WiredTiger (~60 s) antes de medir.

    A conta do projeto é `dataSize + indexSize` (o tamanho sem compressão) abaixo de 400 MB: é o que o
    Atlas M0 conta contra a cota de 512 MB (a carga de 0,035 parou com `dataSize` = 512,08 MB, "over your
    space quota"). `dentro_da_meta` e `dentro_da_cota_m0` usam essa soma. O tamanho comprimido
    (`storageSize + indexSize`) fica no arquivo só como informação.
    """
    time.sleep(espera)
    banco = db.command("dbStats")
    colecoes = {}
    for nome in COLECOES:
        st = db.command("collStats", nome)
        colecoes[nome] = {
            "documentos": st["count"],
            "size": st["size"],
            "avgObjSize": st.get("avgObjSize"),
            "storageSize": st["storageSize"],
            "totalIndexSize": st["totalIndexSize"],
            "indexSizes": st.get("indexSizes", {}),
        }
    sem_compressao = (banco["dataSize"] + banco["indexSize"]) / 1e6
    auxiliares = [colecoes[n] for n in COLECOES if n != "fato_celulas"]
    manifesto = RAIZ / "data" / "gold" / "servico" / "manifesto.json"
    fracao = json.loads(manifesto.read_text(encoding="utf-8"))["fracao"] if manifesto.exists() else None
    return {
        "fracao": fracao,
        "dbStats": {k: banco[k] for k in ("collections", "views", "objects", "avgObjSize", "dataSize", "storageSize", "indexes", "indexSize", "totalSize") if k in banco},
        "dataSize_mais_indexSize_mb": round(sem_compressao, 2),
        "limite_mb": LIMITE_MB,
        "dentro_da_meta": sem_compressao < LIMITE_MB,
        "cota_m0_mb": COTA_M0_MB,
        "dentro_da_cota_m0": sem_compressao < COTA_M0_MB,
        "storageSize_mais_indexSize_mb": round((banco["storageSize"] + banco["indexSize"]) / 1e6, 2),
        "colecoes_auxiliares_mb": {
            "dataSize": round(sum(c["size"] for c in auxiliares) / 1e6, 2),
            "indices": round(sum(c["totalIndexSize"] for c in auxiliares) / 1e6, 2),
        },
        "colecoes": colecoes,
        "segundos": {k: round(v, 1) for k, v in (tempos or {}).items()},
    }


def main() -> None:
    """`python -m mongodb.carga [pasta]` carrega e mede; `python -m mongodb.carga --medir` só mede."""
    medir = "--medir" in sys.argv
    argumentos = [a for a in sys.argv[1:] if a != "--medir"]
    pasta = Path(argumentos[0]) if argumentos else Path("data/gold/servico")
    cliente, db = conectar()
    destino = AQUI / "tamanho.json"
    if medir:  # sem recarregar: só lê dbStats e collStats e mantém os tempos da última carga
        tempos = json.loads(destino.read_text(encoding="utf-8")).get("segundos", {}) if destino.exists() else {}
        espera = 2
    else:
        tempos = carregar(pasta=pasta, db=db)
        espera = 75
        print("[carga] medindo o tamanho (espera o checkpoint do WiredTiger)...", flush=True)
    tamanho = medir_tamanho(db, tempos, espera=espera)
    destino.write_text(json.dumps(tamanho, indent=2, ensure_ascii=False), encoding="utf-8")
    print(
        f"[carga] dataSize + indexSize = {tamanho['dataSize_mais_indexSize_mb']} MB "
        f"(meta < {LIMITE_MB} MB, dentro da meta: {tamanho['dentro_da_meta']}; cota do M0 {COTA_M0_MB} MB); "
        f"comprimido (informativo): {tamanho['storageSize_mais_indexSize_mb']} MB; "
        f"gravado em {destino.relative_to(RAIZ)}"
    )
    cliente.close()


if __name__ == "__main__":
    main()

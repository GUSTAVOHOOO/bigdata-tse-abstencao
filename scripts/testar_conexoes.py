"""Testa as conexões com o Supabase e o MongoDB Atlas usando os usuários de carga e de leitura.

Para cada banco: o usuário de carga cria, grava e apaga um objeto de teste; o usuário de leitura
consegue ler e NÃO consegue gravar. Mede também a latência de rede (SELECT 1 / ping).

Uso: .venv/Scripts/python.exe scripts/testar_conexoes.py
"""
import os
import statistics
import sys
import time

import psycopg
from dotenv import load_dotenv
from pymongo import MongoClient
from pymongo.errors import OperationFailure

load_dotenv()
falhas: list[str] = []


def checar(nome: str, ok: bool, detalhe: str = "") -> None:
    print(f"  [{'OK' if ok else 'FALHA'}] {nome}{' - ' + detalhe if detalhe else ''}")
    if not ok:
        falhas.append(nome)


def latencia(fn, n: int = 5) -> float:
    tempos = []
    for _ in range(n):
        t = time.perf_counter()
        fn()
        tempos.append((time.perf_counter() - t) * 1000)
    return statistics.median(tempos[1:])  # descarta a primeira (fria)


def testar_supabase() -> None:
    print("Supabase (PostgreSQL)")
    with psycopg.connect(os.environ["SUPABASE_DB_URL"], autocommit=True) as c:
        versao = c.execute("show server_version").fetchone()[0]
        checar("carga conecta", True, f"Postgres {versao}")
        ms = latencia(lambda: c.execute("select 1").fetchone())
        checar("latência SELECT 1", True, f"{ms:.0f} ms (mediana)")
        c.execute("drop table if exists dw._teste_conexao")
        c.execute("create table dw._teste_conexao (id int primary key)")
        c.execute("insert into dw._teste_conexao values (1), (2)")
        checar("carga grava no esquema dw", True)
        try:
            with psycopg.connect(os.environ["SUPABASE_DB_URL_LEITURA"], autocommit=True) as r:
                n = r.execute("select count(*) from dw._teste_conexao").fetchone()[0]
                checar("leitura lê dw", n == 2, f"{n} linhas")
                try:
                    r.execute("insert into dw._teste_conexao values (3)")
                    checar("leitura NÃO grava", False, "insert foi aceito")
                except psycopg.Error as e:
                    checar("leitura NÃO grava", True, type(e).__name__)
        finally:
            c.execute("drop table if exists dw._teste_conexao")
        tam = c.execute("select pg_size_pretty(pg_database_size(current_database()))").fetchone()[0]
        checar("tamanho do banco", True, tam)


def testar_mongo() -> None:
    print("MongoDB Atlas")
    nome_db = os.environ["MONGODB_DB"]
    carga = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=15000)
    db = carga[nome_db]
    info = carga.server_info()
    checar("carga conecta", True, f"MongoDB {info['version']}")
    ms = latencia(lambda: db.command("ping"))
    checar("latência ping", True, f"{ms:.0f} ms (mediana)")
    col = db["_teste_conexao"]
    col.drop()
    col.insert_many([{"_id": 1}, {"_id": 2}])
    checar("carga grava", True)
    try:
        leitura = MongoClient(os.environ["MONGODB_URI_LEITURA"], serverSelectionTimeoutMS=15000)
        n = leitura[nome_db]["_teste_conexao"].count_documents({})
        checar("leitura lê", n == 2, f"{n} documentos")
        try:
            leitura[nome_db]["_teste_conexao"].insert_one({"_id": 3})
            checar("leitura NÃO grava", False, "insert foi aceito")
        except OperationFailure as e:
            checar("leitura NÃO grava", True, f"código {e.code}")
        leitura.close()
    finally:
        col.drop()
    stats = db.command("dbstats")
    checar("db.stats", True, f"{(stats['dataSize'] + stats['indexSize']) / 1e6:.2f} MB (dados + índices)")
    carga.close()


if __name__ == "__main__":
    for teste in (testar_supabase, testar_mongo):
        try:
            teste()
        except Exception as e:  # noqa: BLE001 - relata qualquer falha de conexão
            checar(teste.__name__, False, f"{type(e).__name__}: {e}")
    print("\nTudo certo." if not falhas else f"\n{len(falhas)} falha(s): {falhas}")
    sys.exit(1 if falhas else 0)

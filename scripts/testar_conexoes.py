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
        testar_supabase_tabelas_reais()


def testar_supabase_tabelas_reais() -> None:
    """Com o usuário somente leitura: `select` nas tabelas reais do `dw` funciona e `insert` é recusado.

    Só roda depois da carga (Task 6); sem as tabelas, avisa e segue. O `insert` fica numa transação
    desfeita, para não deixar rastro caso o banco o aceitasse por engano.
    """
    tabelas = ("dim_tempo", "dim_local", "fato_recorte", "agg_uf_eleicao_turno")
    with psycopg.connect(os.environ["SUPABASE_DB_URL_LEITURA"]) as r:
        existentes = {t for (t,) in r.execute("select tablename from pg_tables where schemaname = 'dw'").fetchall()}
        r.rollback()
        if not set(tabelas) <= existentes:
            print("  [aviso] tabelas reais do dw ainda não carregadas; teste de leitura nelas pulado")
            return
        for t in tabelas:
            n = r.execute(f"select count(*) from dw.{t}").fetchone()[0]
            checar(f"leitura lê dw.{t}", n > 0, f"{n} linhas")
        r.rollback()
        for comando in (
            "insert into dw.dim_tempo (sk_tempo) values (-1)",
            "update dw.dim_tempo set ano = 0",
            "delete from dw.agg_uf_eleicao_turno",
            "create table dw._intruso (id int)",
        ):
            try:
                r.execute(comando)
                checar(f"leitura NÃO executa `{comando.split()[0]}`", False, "comando foi aceito")
            except psycopg.Error as e:
                checar(f"leitura NÃO executa `{comando.split()[0]}`", True, type(e).__name__)
            finally:
                r.rollback()
        # O usuário abre transações somente leitura por padrão; pedindo escrita, é a falta de privilégio que recusa.
        try:
            r.execute("set transaction read write")
            r.execute("insert into dw.dim_tempo (sk_tempo) values (-1)")
            checar("leitura sem privilégio de INSERT (mesmo com transação de escrita)", False, "insert foi aceito")
        except psycopg.errors.InsufficientPrivilege as e:
            checar("leitura sem privilégio de INSERT (mesmo com transação de escrita)", True, type(e).__name__)
        except psycopg.Error as e:
            checar("leitura sem privilégio de INSERT (mesmo com transação de escrita)", False, type(e).__name__)
        finally:
            r.rollback()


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
    testar_mongo_colecoes_reais()
    carga.close()


def testar_mongo_colecoes_reais() -> None:
    """Com o usuário somente leitura: `find` e `aggregate` nas coleções reais funcionam; escrita é recusada.

    Só roda depois da carga (Task 7); sem as coleções, avisa e segue. As sondas que destroem ou criam
    coisas (`drop`, `create_index`, `create_collection`) usam uma coleção de rascunho, `_intruso`, nunca
    as coleções reais. As de escrita (`insert`, `update`, `delete`) usam um `_id` que não existe
    (`intruso`). Se o banco aceitar alguma por engano, o teste falha e o usuário de carga (`etl_carga`)
    desfaz o que ficou: apaga o documento `intruso` e a coleção `_intruso`.
    """
    nome_db = os.environ["MONGODB_DB"]
    carga = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=15000)
    leitura = MongoClient(os.environ["MONGODB_URI_LEITURA"], serverSelectionTimeoutMS=15000)
    try:
        db = leitura[nome_db]
        colecoes = ("fato_celulas", "municipios", "agg_uf_eleicao_turno")
        if not set(colecoes) <= set(db.list_collection_names()):
            print("  [aviso] coleções reais ainda não carregadas; teste de leitura nelas pulado")
            return
        for c in colecoes:
            doc = db[c].find_one()
            n = db[c].estimated_document_count()
            checar(f"leitura faz find em {c}", doc is not None and n > 0, f"{n} documentos")
        agg = list(db["fato_celulas"].aggregate([{"$match": {"tempo.ano": 2022, "tempo.turno": 1}}, {"$limit": 5}]))
        checar("leitura faz aggregate em fato_celulas", len(agg) == 5)
        tentativas = {
            "insert_one": lambda: db["fato_celulas"].insert_one({"_id": "intruso"}),
            "update_one": lambda: db["agg_uf_eleicao_turno"].update_one({"_id": "intruso"}, {"$set": {"intruso": 1}}),
            "delete_one": lambda: db["municipios"].delete_one({"_id": "intruso"}),
            "create_index": lambda: db["_intruso"].create_index("intruso"),
            "drop": lambda: db["_intruso"].drop(),
            "create_collection": lambda: db.create_collection("_intruso"),
        }
        aceitos = []
        for nome, tentar in tentativas.items():
            try:
                tentar()
                aceitos.append(nome)
                checar(f"leitura NÃO executa {nome}", False, "comando foi aceito")
            except OperationFailure as e:
                checar(f"leitura NÃO executa {nome}", True, f"código {e.code}")
        if aceitos:  # limpeza com o usuário de carga, só se algo foi aceito por engano
            alvo = carga[nome_db]
            alvo["fato_celulas"].delete_many({"_id": "intruso"})
            alvo["agg_uf_eleicao_turno"].update_many({"intruso": {"$exists": True}}, {"$unset": {"intruso": ""}})
            alvo["_intruso"].drop()
            print(f"  [limpeza] sobras de {aceitos} removidas com o usuário de carga")
        sobrou = carga[nome_db]["fato_celulas"].count_documents({"_id": "intruso"})
        campo = carga[nome_db]["agg_uf_eleicao_turno"].count_documents({"intruso": {"$exists": True}})
        sem_rascunho = "_intruso" not in carga[nome_db].list_collection_names()
        checar("nada foi gravado pelo usuário de leitura", sobrou == 0 and campo == 0 and sem_rascunho)
    finally:
        leitura.close()
        carga.close()


if __name__ == "__main__":
    for teste in (testar_supabase, testar_mongo):
        try:
            teste()
        except Exception as e:  # noqa: BLE001 - relata qualquer falha de conexão
            checar(teste.__name__, False, f"{type(e).__name__}: {e}")
    print("\nTudo certo." if not falhas else f"\n{len(falhas)} falha(s): {falhas}")
    sys.exit(1 if falhas else 0)

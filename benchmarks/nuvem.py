"""Experimentos E9–E12 (Supabase e MongoDB Atlas, ambos em sa-east-1) e E9 em Spark SQL.

Rodam no host, exceto `spark_sql` (E9) e `spark_jdbc` (E12), que precisam do Spark e rodam no contêiner.
As credenciais vêm do `.env` e nunca são impressas nem gravadas. As consultas usam os usuários de leitura;
só o E11 (apagar e recriar índices) e o E12 (tabelas e coleções descartáveis) usam os de escrita.
"""
from __future__ import annotations

import functools
import json
import os
import re
import time
from pathlib import Path
from urllib.parse import unquote, urlparse

import pandas as pd

from benchmarks import experimentos as ex
from benchmarks.medicao import FalhaCota
from benchmarks.registro import hardware

RAIZ = ex.RAIZ
PASTA_SERVICO = RAIZ / "data" / "gold" / "servico"
OBS_REGIAO = f"região {ex.REGIAO}"
CHAVE_NATURAL = ["sk_tempo", "sk_local", "nr_zona", "sk_faixa_etaria", "sk_escolaridade", "sk_perfil"]
LINHAS_E12 = 100_000
TABELA_E12 = "_bench_carga"


# --------------------------------------------------------------------------------------------------
# Conexões e latência de rede
# --------------------------------------------------------------------------------------------------
def _carregar_env() -> None:
    from dotenv import load_dotenv

    load_dotenv(RAIZ / ".env")


def pg(escrita: bool = False):
    import psycopg

    _carregar_env()
    return psycopg.connect(os.environ["SUPABASE_DB_URL" if escrita else "SUPABASE_DB_URL_LEITURA"], autocommit=True)


def mongo(escrita: bool = False):
    from pymongo import MongoClient

    _carregar_env()
    cliente = MongoClient(os.environ["MONGODB_URI" if escrita else "MONGODB_URI_LEITURA"], serverSelectionTimeoutMS=30000)
    cliente.admin.command("ping")  # aquece a conexão (TLS e handshake) para que nenhuma medição pague por isso
    return cliente, cliente[os.environ["MONGODB_DB"]]


def latencia_pg(conn) -> float:
    t = time.perf_counter()
    conn.execute("select 1").fetchone()
    return (time.perf_counter() - t) * 1000


def latencia_mongo(cliente) -> float:
    t = time.perf_counter()
    cliente.admin.command("ping")
    return (time.perf_counter() - t) * 1000


def _rodar_db(base: dict, fn, repeticoes: int, latencia, *, extras_fn=None, cancelar=None, hw: str | None = None) -> None:
    """Uma configuração de banco: mede a latência (SELECT 1 ou ping) antes de cada repetição."""
    estado: dict = {}

    def antes(i: int) -> None:
        estado["lat"] = round(latencia(), 2)

    def extras(m, i: int) -> dict:
        d = {"latencia_rede_ms": estado["lat"]}
        if extras_fn:
            d.update(extras_fn(m, i, estado))
        return d

    ex.rodar_config(base, lambda: fn(estado), repeticoes, hw=hw or hardware(), isolado=False, cancelar=cancelar, antes=antes, extras=extras)


def _procurar(obj, chave: str, achado: list | None = None) -> list:
    achado = [] if achado is None else achado
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == chave and isinstance(v, (int, float)):
                achado.append(v)
            else:
                _procurar(v, chave, achado)
    elif isinstance(obj, list):
        for v in obj:
            _procurar(v, chave, achado)
    return achado


def tempo_servidor_pg(conn, sql: str) -> float:
    plano = conn.execute("explain (analyze, format json) " + sql).fetchone()[0]
    if isinstance(plano, str):
        plano = json.loads(plano)
    return float(plano[0]["Execution Time"])


def tempo_servidor_mongo(db, cid: str) -> float | None:
    from mongodb import pipelines

    tempos = _procurar(pipelines.plano(db, cid), "executionTimeMillis")
    return float(max(tempos)) if tempos else None


def _consultas_sql() -> dict[str, str]:
    from supabase.consultas import carregar

    return carregar()


# --------------------------------------------------------------------------------------------------
# E9 — C1 a C10 em Spark SQL, Supabase e MongoDB (com a latência de rede)
# --------------------------------------------------------------------------------------------------
def e9(repeticoes: int, tecnologias: list[str] | None = None, **_) -> None:
    from mongodb import pipelines

    for tec in tecnologias or ["supabase", "mongodb_atlas"]:
        if tec == "spark_sql":
            from warehouse.consultas import FATO_LITERAL, carregar

            spark = ex.sessao_spark("bench-E9")
            try:
                for cid, sql in carregar().items():
                    s = sql.replace(FATO_LITERAL, "dw.fato_recorte")
                    base = dict(experimento="E9", tecnologia="spark_sql", formato="parquet", fracao_dados="recorte", executores=4, consulta=cid)
                    ex._rodar_spark(base, spark, lambda s=s: len(spark.sql(s).collect()), repeticoes,
                                    observacao="Spark SQL no YARN sobre dw.fato_recorte; sem latência de rede externa")
            finally:
                spark.stop()
        elif tec == "supabase":
            for cid, sql in _consultas_sql().items():
                conn = pg()
                try:
                    base = dict(experimento="E9", tecnologia="supabase", formato="postgres", fracao_dados="recorte", consulta=cid,
                                observacao=f"{OBS_REGIAO}; usuário de leitura; conexão nova por consulta")
                    _rodar_db(base, lambda estado, sql=sql, conn=conn: len(conn.execute(sql).fetchall()), repeticoes,
                              lambda conn=conn: latencia_pg(conn), cancelar=conn.cancel)
                finally:
                    conn.close()
        elif tec == "mongodb_atlas":
            for cid in pipelines.PIPELINES:
                cliente, db = mongo()
                try:
                    base = dict(experimento="E9", tecnologia="mongodb_atlas", formato="documento", fracao_dados="recorte", consulta=cid,
                                observacao=f"{OBS_REGIAO}; usuário de leitura; conexão nova por consulta")
                    _rodar_db(base, lambda estado, cid=cid, db=db: len(pipelines.executar(db, cid)), repeticoes,
                              lambda cliente=cliente: latencia_mongo(cliente))
                finally:
                    cliente.close()
        else:
            raise ValueError(f"E9: tecnologia desconhecida {tec}")


# --------------------------------------------------------------------------------------------------
# E10 — tempo do servidor (EXPLAIN ANALYZE e executionStats) contra o tempo no cliente
# --------------------------------------------------------------------------------------------------
def e10(repeticoes: int, tecnologias: list[str] | None = None, **_) -> None:
    from mongodb import pipelines

    for tec in tecnologias or ["supabase", "mongodb_atlas"]:
        if tec == "supabase":
            for cid, sql in _consultas_sql().items():
                conn = pg()
                try:
                    def fn(estado, sql=sql, conn=conn) -> None:
                        estado["srv"] = tempo_servidor_pg(conn, sql)

                    base = dict(experimento="E10", tecnologia="supabase", formato="postgres", fracao_dados="recorte", consulta=cid,
                                observacao=f"{OBS_REGIAO}; tempo_s é o do comando EXPLAIN (ANALYZE, FORMAT JSON) no cliente; tempo_servidor_ms é o Execution Time")
                    _rodar_db(base, fn, repeticoes, lambda conn=conn: latencia_pg(conn), cancelar=conn.cancel,
                              extras_fn=lambda m, i, estado: {"tempo_servidor_ms": estado["srv"]})
                finally:
                    conn.close()
        elif tec == "mongodb_atlas":
            for cid in pipelines.PIPELINES:
                cliente, db = mongo()
                try:
                    def fn(estado, cid=cid, db=db) -> None:
                        estado["srv"] = tempo_servidor_mongo(db, cid)

                    base = dict(experimento="E10", tecnologia="mongodb_atlas", formato="documento", fracao_dados="recorte", consulta=cid,
                                observacao=f"{OBS_REGIAO}; tempo_s é o do comando explain(executionStats) no cliente; tempo_servidor_ms é o maior executionTimeMillis do plano")
                    _rodar_db(base, fn, repeticoes, lambda cliente=cliente: latencia_mongo(cliente),
                              extras_fn=lambda m, i, estado: {"tempo_servidor_ms": estado["srv"]})
                finally:
                    cliente.close()
        else:
            raise ValueError(f"E10: tecnologia desconhecida {tec}")


# --------------------------------------------------------------------------------------------------
# E11 — com e sem índices (apaga, mede e recria exatamente; confere no fim)
# --------------------------------------------------------------------------------------------------
EVIDENCIA_E11 = ex.PASTA_DADOS / "e11_indices.json"


def indices_sql() -> dict[str, str]:
    """`{nome: comando}` dos índices de `supabase/indices.sql`, na ordem do arquivo."""
    texto = (RAIZ / "supabase" / "indices.sql").read_text(encoding="utf-8")
    sem_comentarios = "\n".join(l for l in texto.splitlines() if not l.strip().startswith("--"))
    saida = {}
    for cmd in (c.strip() for c in sem_comentarios.split(";")):
        m = re.match(r"create\s+(?:unique\s+)?index\s+(\w+)\s+on", cmd, re.IGNORECASE)
        if m:
            saida[m.group(1)] = cmd
    return saida


def indices_pg(conn) -> dict[str, str]:
    return dict(conn.execute("select indexname, indexdef from pg_indexes where schemaname = 'dw' order by indexname").fetchall())


COLECOES_E11 = ("fato_celulas", "municipios")


def indices_mongo(db) -> dict[str, dict[str, list]]:
    """`{coleção: {nome: {"key": [[campo, direção], ...], "opcoes": {...}}}}` das coleções que as consultas usam."""
    saida = {}
    for c in COLECOES_E11:
        saida[c] = {}
        for nome, info in db[c].index_information().items():
            opcoes = {k: v for k, v in info.items() if k not in ("v", "key", "ns")}
            saida[c][nome] = {"key": [list(par) for par in info["key"]], "opcoes": opcoes}
    return saida


def apagar_indices_mongo(db, indices: dict) -> None:
    for c, por_nome in indices.items():
        for nome in por_nome:
            if nome != "_id_":
                db[c].drop_index(nome)


def recriar_indices_mongo(db, indices: dict) -> None:
    """Recria, com o mesmo nome, a mesma chave e as mesmas opções, os índices que faltam."""
    for c, por_nome in indices.items():
        atuais = db[c].index_information()
        for nome, info in por_nome.items():
            if nome != "_id_" and nome not in atuais:
                db[c].create_index([tuple(par) for par in info["key"]], name=nome, **info["opcoes"])


def _medir_estado_e11(repeticoes: int, estado_indices: str, tecnologias: list[str]) -> None:
    from mongodb import pipelines

    if "supabase" in tecnologias:
        for cid, sql in _consultas_sql().items():
            conn = pg()
            try:
                def extras_srv(m, i, estado, sql=sql, conn=conn):
                    return {"tempo_servidor_ms": tempo_servidor_pg(conn, sql)}

                base = dict(experimento="E11", tecnologia="supabase", formato=estado_indices, fracao_dados="recorte", consulta=cid,
                            observacao=f"{OBS_REGIAO}; tempo_servidor_ms vem de um EXPLAIN ANALYZE logo depois da execução medida")
                _rodar_db(base, lambda estado, sql=sql, conn=conn: len(conn.execute(sql).fetchall()), repeticoes,
                          lambda conn=conn: latencia_pg(conn), cancelar=conn.cancel, extras_fn=extras_srv)
            finally:
                conn.close()
    if "mongodb_atlas" in tecnologias:
        for cid in pipelines.PIPELINES:
            cliente, db = mongo()
            try:
                def extras_srv(m, i, estado, cid=cid, db=db):
                    return {"tempo_servidor_ms": tempo_servidor_mongo(db, cid)}

                base = dict(experimento="E11", tecnologia="mongodb_atlas", formato=estado_indices, fracao_dados="recorte", consulta=cid,
                            observacao=f"{OBS_REGIAO}; tempo_servidor_ms vem de um explain(executionStats) logo depois da execução medida")
                _rodar_db(base, lambda estado, cid=cid, db=db: len(pipelines.executar(db, cid)), repeticoes,
                          lambda cliente=cliente: latencia_mongo(cliente), extras_fn=extras_srv)
            finally:
                cliente.close()


def e11(repeticoes: int, tecnologias: list[str] | None = None, **_) -> None:
    """Mede com índices, apaga os índices, mede sem eles e RECRIA tudo (mesmo se algo falhar no meio)."""
    tecnologias = tecnologias or ["supabase", "mongodb_atlas"]
    evidencia: dict = {"inicio": time.strftime("%Y-%m-%dT%H:%M:%S%z")}
    _medir_estado_e11(repeticoes, "com_indices", tecnologias)

    conn_w = pg(escrita=True) if "supabase" in tecnologias else None
    cliente_w, db_w = mongo(escrita=True) if "mongodb_atlas" in tecnologias else (None, None)
    antes_pg = indices_pg(conn_w) if conn_w else {}
    antes_mongo = indices_mongo(db_w) if db_w is not None else {}
    comandos = indices_sql()
    evidencia.update(supabase_antes=antes_pg, mongo_antes=antes_mongo)
    EVIDENCIA_E11.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCIA_E11.write_text(json.dumps(evidencia, indent=2, ensure_ascii=False), encoding="utf-8")  # cópia de segurança antes de apagar
    try:
        if conn_w:
            for nome in comandos:
                if nome in antes_pg:
                    conn_w.execute(f"drop index dw.{nome}")
            ex.log(f"E11: índices do Supabase apagados: {sorted(set(antes_pg) & set(comandos))}")
        if db_w is not None:
            apagar_indices_mongo(db_w, antes_mongo)
            ex.log("E11: índices do Mongo apagados (fato_celulas e municipios, menos _id_)")
        _medir_estado_e11(repeticoes, "sem_indices", tecnologias)
    finally:
        if conn_w:
            atuais = indices_pg(conn_w)
            for nome, cmd in comandos.items():
                if nome not in atuais:
                    conn_w.execute(cmd)
        if db_w is not None:
            recriar_indices_mongo(db_w, antes_mongo)
        depois_pg = indices_pg(conn_w) if conn_w else {}
        depois_mongo = indices_mongo(db_w) if db_w is not None else {}
        evidencia.update(
            supabase_depois=depois_pg, mongo_depois=depois_mongo,
            supabase_igual=depois_pg == antes_pg, mongo_igual=depois_mongo == antes_mongo,
            fim=time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        )
        EVIDENCIA_E11.write_text(json.dumps(evidencia, indent=2, ensure_ascii=False), encoding="utf-8")
        ex.log(f"E11: índices recriados; Supabase igual ao de antes: {depois_pg == antes_pg}; Mongo igual ao de antes: {depois_mongo == antes_mongo}")
        if conn_w:
            conn_w.close()
        if cliente_w is not None:
            cliente_w.close()


# --------------------------------------------------------------------------------------------------
# E12 — carga: COPY × JDBC (Postgres) e insert_many com lotes de 1.000, 5.000 e 20.000 (Mongo)
# --------------------------------------------------------------------------------------------------
def subconjunto_e12() -> Path:
    """As primeiras 100.000 linhas da fato do recorte, ordenadas pela chave natural (mesmas para os três métodos)."""
    destino = ex.PASTA_DADOS / "subconjunto_e12.parquet"
    if not destino.exists():
        df = pd.read_parquet(PASTA_SERVICO / "fato_recorte.parquet").sort_values(CHAVE_NATURAL).head(LINHAS_E12).reset_index(drop=True)
        destino.parent.mkdir(parents=True, exist_ok=True)
        df.to_parquet(destino, index=False)
    return destino


def _preparar_tabela(conn) -> None:
    conn.execute(f"drop table if exists dw.{TABELA_E12}")
    conn.execute(f"create table dw.{TABELA_E12} (like dw.fato_recorte)")


def _conferir_e_apagar_tabela(conn) -> dict:
    n = conn.execute(f"select count(*) from dw.{TABELA_E12}").fetchone()[0]
    mb = conn.execute(f"select pg_total_relation_size('dw.{TABELA_E12}')").fetchone()[0] / 1e6
    conn.execute(f"drop table if exists dw.{TABELA_E12}")
    if n != LINHAS_E12:
        raise RuntimeError(f"E12: a tabela descartável ficou com {n} linhas, esperado {LINHAS_E12}")
    return {"tamanho_mb": round(mb, 2)}


def _stats_mongo(db) -> dict:
    s = db.command("dbStats")
    return {"dataSize": s["dataSize"], "indexSize": s["indexSize"], "storageSize": s["storageSize"]}


def _fmt_stats(s: dict) -> str:
    return f"dataSize={s['dataSize'] / 1e6:.1f} MB, indexSize={s['indexSize'] / 1e6:.1f} MB"


def e12(repeticoes: int, tecnologias: list[str] | None = None, **_) -> None:
    tecnologias = tecnologias or ["copy", "mongodb_atlas"]
    subconjunto = subconjunto_e12()
    for tec in tecnologias:
        if tec == "copy":
            from supabase.carga import _copiar

            conn = pg(escrita=True)
            try:
                base = dict(experimento="E12", tecnologia="supabase", formato="postgres", fracao_dados=f"{LINHAS_E12} linhas", consulta="copy",
                            observacao=f"{OBS_REGIAO}; COPY por lotes de 200.000 linhas (supabase.carga._copiar) para dw.{TABELA_E12}, que é apagada a cada repetição")
                ex.rodar_config(
                    base, lambda: _copiar(conn, TABELA_E12, subconjunto), repeticoes, hw=hardware(), isolado=False, cancelar=conn.cancel,
                    antes=lambda i: _preparar_tabela(conn), extras=lambda m, i: _conferir_e_apagar_tabela(conn),
                )
            finally:
                conn.execute(f"drop table if exists dw.{TABELA_E12}")
                conn.close()
        elif tec == "spark_jdbc":
            _e12_jdbc(repeticoes, subconjunto)
        elif tec == "mongodb_atlas":
            _e12_mongo(repeticoes, subconjunto)
        else:
            raise ValueError(f"E12: tecnologia desconhecida {tec}")


def _e12_jdbc(repeticoes: int, subconjunto: Path) -> None:
    _carregar_env()
    u = urlparse(os.environ["SUPABASE_DB_URL"])
    url = f"jdbc:postgresql://{u.hostname}:{u.port or 5432}{u.path}?sslmode=require&prepareThreshold=0"
    props = {"user": unquote(u.username or ""), "password": unquote(u.password or ""), "driver": "org.postgresql.Driver", "batchsize": "10000"}
    spark = ex.sessao_spark("bench-E12", master="local[4]", conf={"spark.driver.memory": "2g", "spark.jars.packages": "org.postgresql:postgresql:42.7.4"})
    conn = pg(escrita=True)
    try:
        df = spark.read.parquet(f"file://{subconjunto.as_posix()}").cache()
        df.count()

        def escrever() -> int:
            df.write.jdbc(url, f"dw.{TABELA_E12}", mode="append", properties=props)
            return LINHAS_E12

        base = dict(experimento="E12", tecnologia="spark_jdbc", formato="postgres", fracao_dados=f"{LINHAS_E12} linhas", executores=4,
                    consulta="jdbc_batch10000",
                    observacao=f"{OBS_REGIAO}; Spark local[4] no contêiner, df.write.jdbc(batchsize=10000) para dw.{TABELA_E12}; leitura do Parquet fora da medição")
        ex.rodar_config(
            base, escrever, repeticoes, hw=ex.hw_spark("Spark 3.5.5 local[4], driver 2g; driver JDBC org.postgresql:postgresql:42.7.4"),
            isolado=False, cancelar=lambda: spark.sparkContext.cancelAllJobs(),
            antes=lambda i: _preparar_tabela(conn), extras=lambda m, i: _conferir_e_apagar_tabela(conn),
        )
    finally:
        conn.execute(f"drop table if exists dw.{TABELA_E12}")
        conn.close()
        spark.stop()


def _e12_mongo(repeticoes: int, subconjunto: Path) -> None:
    from pymongo.errors import BulkWriteError, OperationFailure, WriteError

    from mongodb.carga import DIMENSOES, _inserir
    from mongodb.documentos import fato_para_documentos

    dims = {d: pd.read_parquet(PASTA_SERVICO / f"{d}.parquet") for d in DIMENSOES}
    docs = list(fato_para_documentos(pd.read_parquet(subconjunto), dims))
    assert len(docs) == LINHAS_E12
    cliente, db = mongo(escrita=True)
    try:
        for lote in (1000, 5000, 20000):
            estado: dict = {}

            def antes(i: int, estado=estado) -> None:
                db[TABELA_E12].drop()
                estado["antes"] = _stats_mongo(db)

            def escrever(lote=lote) -> int:
                try:
                    return _inserir(db[TABELA_E12], docs, lote)
                except (BulkWriteError, WriteError, OperationFailure) as e:
                    if "quota" in str(e).lower():
                        raise FalhaCota("cota do Atlas M0 excedida") from e
                    raise

            def extras(m, i: int, estado=estado) -> dict:
                depois = _stats_mongo(db)
                n = db[TABELA_E12].count_documents({})
                db[TABELA_E12].drop()
                if n != LINHAS_E12:
                    raise RuntimeError(f"E12: a coleção descartável ficou com {n} documentos")
                return {"observacao": f"dbStats antes: {_fmt_stats(estado['antes'])}; depois: {_fmt_stats(depois)}"}

            base = dict(experimento="E12", tecnologia="mongodb_atlas", formato="documento", fracao_dados=f"{LINHAS_E12} linhas",
                        consulta=f"insert_many_lote{lote}",
                        observacao=f"{OBS_REGIAO}; insert_many não ordenado em lotes de {lote} para a coleção {TABELA_E12}, apagada a cada repetição; documentos montados antes da medição")
            ex.rodar_config(base, escrever, repeticoes, hw=hardware(), isolado=False, antes=antes, extras=extras)
            db[TABELA_E12].drop()
    finally:
        db[TABELA_E12].drop()
        cliente.close()


EXPERIMENTOS = {"E9": e9, "E10": e10, "E11": e11, "E12": e12}

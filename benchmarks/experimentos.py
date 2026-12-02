"""Experimentos E1–E12 do benchmark da Parte 2 (protocolo do PDF: 1 execução fria + ≥ 5 quentes).

Uso (cada experimento diz onde roda):
    # host (pandas e DuckDB do E1; Supabase e Mongo de E9–E12)
    .venv/Scripts/python.exe -m benchmarks.experimentos E1 --tecnologias pandas,duckdb
    # contêiner (Spark)
    MSYS_NO_PATHCONV=1 docker compose exec -T jupyter python -m benchmarks.experimentos E2

Convenções do `resultados.csv`: `repeticao` 0 é a execução fria (`fria=True`); 1…N são as quentes. Quando o
experimento não é sobre uma consulta, a coluna `consulta` guarda a variante medida (por exemplo
`schema_explicito`). Falhas (`falha_memoria`, `falha_timeout`, `falha_cota`) entram em `tempo_s`.
"""
from __future__ import annotations

import argparse
import functools
import json
import os
import sys
import time
import urllib.request
from pathlib import Path
from typing import Callable

if __package__ in (None, ""):  # execução direta: python /repo/benchmarks/experimentos.py
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from benchmarks import cargas
from benchmarks.medicao import Medicao, medir
from benchmarks.registro import CAMINHO_PADRAO, hardware, registrar

RAIZ = Path(__file__).resolve().parent.parent
RESULTADOS = Path(os.environ.get("BENCH_RESULTADOS") or RAIZ / "benchmarks" / "resultados.csv")  # a variável serve a testes de fumaça
PASTA_DADOS = RAIZ / "data" / "benchmarks"
LOG = PASTA_DADOS / "execucao.log"
TIMEOUT_S = 1800
LIMITE_MEM_HOST_MB = 10_240  # RSS máximo da árvore de processos no host antes de contar `falha_memoria`
HDFS = "hdfs://namenode:9000"
HDFS_BRONZE = f"{HDFS}/datalake/bronze/tse"
HDFS_SILVER = f"{HDFS}/datalake/silver/tse"
HDFS_TESTES = f"{HDFS}/benchmarks"
CONF_SPARK = "Spark 3.5.5; executores YARN de 1 núcleo, 1g + 256m de overhead; driver 1500m"
REGIAO = "sa-east-1"


def log(msg: str) -> None:
    linha = f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    print(linha, flush=True)
    PASTA_DADOS.mkdir(parents=True, exist_ok=True)
    with LOG.open("a", encoding="utf-8") as f:
        f.write(linha + "\n")


# --------------------------------------------------------------------------------------------------
# Núcleo: roda 1 execução fria + N quentes de uma configuração e registra cada uma
# --------------------------------------------------------------------------------------------------
def rodar_config(
    base: dict,
    executar: Callable[[], int | None],
    repeticoes: int,
    *,
    hw: str,
    isolado: bool = False,
    limite_mem_mb: float | None = None,
    timeout_s: int = TIMEOUT_S,
    cancelar: Callable[[], None] | None = None,
    antes: Callable[[int], None] | None = None,
    extras: Callable[[Medicao, int], dict] | None = None,
    max_timeouts_seguidos: int = 2,
    caminho: Path = RESULTADOS,
) -> list[Medicao]:
    """Roda `executar` `1 + repeticoes` vezes. `antes(i)` prepara cada execução (limpa cache, mede latência…);
    `extras(medicao, i)` devolve colunas adicionais (shuffle, tarefas, tempo do servidor…).

    Falha de memória é resultado e as repetições seguem. Dois estouros de tempo seguidos encerram a
    configuração (cada um custa 30 minutos); o motivo vai para o log e para o relatório.
    """
    medicoes: list[Medicao] = []
    timeouts = 0
    for i in range(repeticoes + 1):
        if antes:
            antes(i)
        inicio_iso = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        m = medir(executar, timeout_s, isolado=isolado, limite_mem_mb=limite_mem_mb, cancelar=cancelar)
        medicoes.append(m)
        linha = dict(base)
        extra = extras(m, i) if extras and not m.falhou else {}
        observacao = "; ".join(x for x in (base.get("observacao", ""), extra.pop("observacao", ""), m.detalhe) if x)
        linha.update(
            repeticao=i, fria=(i == 0), tempo_s=m.tempo_s, memoria_mb=m.memoria_mb, cpu_pct=m.cpu_pct,
            linhas_resultado=m.linhas, hardware=hw, inicio_iso=inicio_iso, observacao=observacao,
        )
        linha.update(extra)
        registrar(linha, caminho)
        rotulo = f"{base['experimento']} {base['tecnologia']} {base.get('consulta', '')} {base.get('formato', '')} fr={base.get('fracao_dados', '')}"
        t = m.tempo_s if m.falhou else f"{m.tempo_s:.2f} s"
        log(f"{rotulo.strip()} rep={i}{' (fria)' if i == 0 else ''}: {t}")
        timeouts = timeouts + 1 if m.tempo_s == "falha_timeout" else 0
        if timeouts >= max_timeouts_seguidos:
            log(f"  {rotulo.strip()}: {timeouts} estouros de tempo seguidos; repetições restantes não executadas")
            break
    return medicoes


# --------------------------------------------------------------------------------------------------
# Spark: sessão, métricas da REST API e utilitários de HDFS
# --------------------------------------------------------------------------------------------------
def sessao_spark(nome: str, master: str = "yarn", executores: int | None = None, conf: dict | None = None):
    from spark.sessao import criar_sessao

    return criar_sessao(nome, master=master, executores=executores, conf=conf)


def _fs(spark, caminho: str):
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(caminho)
    return hpath.getFileSystem(spark._jsc.hadoopConfiguration()), hpath


def hdfs_rm(spark, caminho: str) -> None:
    fs, p = _fs(spark, caminho)
    if fs.exists(p):
        fs.delete(p, True)


def hdfs_existe(spark, caminho: str) -> bool:
    fs, p = _fs(spark, caminho)
    return bool(fs.exists(p))


def hdfs_mb(spark, caminho: str) -> float:
    """Tamanho lógico (uma réplica) de um caminho do HDFS, em MB (10^6 bytes)."""
    fs, p = _fs(spark, caminho)
    return round(fs.getContentSummary(p).getLength() / 1e6, 2)


class MetricasSpark:
    """`shuffle_mb`, `n_tarefas` e bytes lidos de uma execução, pela REST API do driver (/api/v1/…/stages)."""

    def __init__(self, spark) -> None:
        self.spark = spark
        self.base = spark.sparkContext.uiWebUrl.rstrip("/") + "/api/v1/applications/" + spark.sparkContext.applicationId
        self.vistos: set[tuple[int, int]] = set()
        self.marcar()

    def _estagios(self) -> list[dict]:
        with urllib.request.urlopen(self.base + "/stages", timeout=30) as r:
            return json.loads(r.read().decode("utf-8"))

    def marcar(self) -> None:
        time.sleep(1.5)
        self.vistos = {(s["stageId"], s["attemptId"]) for s in self._estagios()}

    def coletar(self) -> dict:
        time.sleep(2.0)  # o listener da UI atualiza um pouco depois do fim do job
        novos = [s for s in self._estagios() if (s["stageId"], s["attemptId"]) not in self.vistos and s["status"] == "COMPLETE"]
        self.vistos |= {(s["stageId"], s["attemptId"]) for s in self._estagios()}
        return {
            "shuffle_mb": round(sum(s.get("shuffleWriteBytes", 0) for s in novos) / 1e6, 2),
            "n_tarefas": sum(s.get("numCompleteTasks", s.get("numTasks", 0)) for s in novos),
            "entrada_mb": round(sum(s.get("inputBytes", 0) for s in novos) / 1e6, 1),
        }


def extras_spark(metricas: MetricasSpark, com_entrada: bool = True) -> Callable[[Medicao, int], dict]:
    def f(m: Medicao, i: int) -> dict:
        c = metricas.coletar()
        extra = {"shuffle_mb": c["shuffle_mb"], "n_tarefas": c["n_tarefas"]}
        if com_entrada:
            extra["observacao"] = f"entrada_mb={c['entrada_mb']}"
        return extra

    return f


def antes_spark(spark, metricas: MetricasSpark, limpar: bool = True) -> Callable[[int], None]:
    def f(i: int) -> None:
        if limpar:
            spark.catalog.clearCache()
        metricas.marcar()

    return f


def _spark_cancelar(spark) -> Callable[[], None]:
    return lambda: spark.sparkContext.cancelAllJobs()


def hw_spark(extra: str = CONF_SPARK) -> str:
    return hardware(extra)


def _rodar_spark(base: dict, spark, executar, repeticoes: int, *, limpar: bool = True, observacao: str = "", hw: str | None = None, **kw):
    m = MetricasSpark(spark)
    b = dict(base)
    if observacao:
        b["observacao"] = "; ".join(x for x in (b.get("observacao", ""), observacao) if x)
    return rodar_config(
        b, executar, repeticoes, hw=hw or hw_spark(), isolado=False, cancelar=_spark_cancelar(spark),
        antes=antes_spark(spark, m, limpar), extras=extras_spark(m), **kw,
    )


# --------------------------------------------------------------------------------------------------
# E2 — schema explícito × inferência (CSV da Bronze, Spark no YARN)
# --------------------------------------------------------------------------------------------------
def caminhos_hdfs(arquivos: list[Path]) -> list[str]:
    """`data/bronze/tse/2024/x.csv` (host) → `hdfs://namenode:9000/datalake/bronze/tse/ano=2024/x.csv`."""
    return [f"{HDFS_BRONZE}/ano={Path(a).parent.name}/{Path(a).name}" for a in arquivos]


def _acao_e2(spark, caminhos: list[str], explicito: bool) -> int:
    from pyspark.sql import functions as F

    from spark.esquemas import SCHEMA_BRONZE_TSE

    leitor = spark.read.option("sep", ";").option("header", True).option("encoding", "ISO-8859-1")
    df = leitor.schema(SCHEMA_BRONZE_TSE).csv(caminhos) if explicito else leitor.option("inferSchema", True).csv(caminhos)
    r = (
        df.filter(F.col("NR_TURNO").cast("int") == 1)
        .groupBy("ANO_ELEICAO", "SG_UF")
        .agg(F.sum(F.col("QT_APTOS").cast("long")).alias("aptos"), F.sum(F.col("QT_ABSTENCAO").cast("long")).alias("abst"))
    )
    return r.count()


def e2(repeticoes: int, fracoes: list[float] | None = None, **_) -> None:
    fracao = fracoes[0] if fracoes else 0.25
    arquivos = cargas.arquivos_da_fracao(fracao)
    mb = round(sum(a.stat().st_size for a in arquivos) / 1e6)
    spark = sessao_spark("bench-E2")
    try:
        for variante, explicito in (("schema_explicito", True), ("inferencia", False)):
            base = dict(experimento="E2", tecnologia="spark_cluster", formato="csv", fracao_dados=fracao, executores=4, consulta=variante)
            _rodar_spark(base, spark, functools.partial(_acao_e2, spark, caminhos_hdfs(arquivos), explicito), repeticoes,
                         observacao=f"{len(arquivos)} arquivos, {mb} MB de CSV; ler + filtrar turno 1 + somar por ano × UF")
    finally:
        spark.stop()


# --------------------------------------------------------------------------------------------------
# E4 — CSV × Parquet snappy × Parquet zstd (escrita, tamanho e leitura da fato da Gold)
# --------------------------------------------------------------------------------------------------
FORMATOS_E4 = {
    "csv": ("csv", {"header": "true"}),
    "parquet_snappy": ("parquet", {"compression": "snappy"}),
    "parquet_zstd": ("parquet", {"compression": "zstd"}),
}


def _escrever_e4(spark, nome: str) -> None:
    fmt, opcoes = FORMATOS_E4[nome]
    spark.table("dw.fato_comparecimento").write.mode("overwrite").format(fmt).options(**opcoes).save(f"{HDFS_TESTES}/e4/{nome}")


def _ler_e4(spark, nome: str) -> int:
    from pyspark.sql import functions as F

    fmt, _ = FORMATOS_E4[nome]
    caminho = f"{HDFS_TESTES}/e4/{nome}"
    if fmt == "csv":
        df = spark.read.option("header", True).schema(spark.table("dw.fato_comparecimento").schema).csv(caminho)
    else:
        df = spark.read.parquet(caminho)
    return len(df.groupBy("ano").agg(F.sum("qt_aptos"), F.sum("qt_abstencao")).collect())


def e4(repeticoes: int, **_) -> None:
    spark = sessao_spark("bench-E4")
    try:
        linhas = spark.table("dw.fato_comparecimento").count()
        for nome in FORMATOS_E4:
            fmt = nome
            base = dict(experimento="E4", tecnologia="spark_cluster", formato=fmt, fracao_dados=1.0, executores=4, consulta="escrita")
            tamanhos: list[float] = []

            def extras_escrita(m, i, base_tam=tamanhos, fmt=fmt):
                mb = hdfs_mb(spark, f"{HDFS_TESTES}/e4/{fmt}")
                base_tam.append(mb)
                return {"tamanho_mb": mb, **extras_spark_instancia(m, i)}

            met = MetricasSpark(spark)
            extras_spark_instancia = extras_spark(met)
            rodar_config(base, functools.partial(_escrever_e4, spark, nome), repeticoes, hw=hw_spark(), isolado=False,
                         cancelar=_spark_cancelar(spark), antes=antes_spark(spark, met), extras=extras_escrita)
            base_l = dict(base, consulta="leitura_agregada", tamanho_mb=tamanhos[-1] if tamanhos else "")
            _rodar_spark(base_l, spark, functools.partial(_ler_e4, spark, nome), repeticoes,
                         observacao=f"fato_comparecimento ({linhas} linhas); soma por ano")
    finally:
        spark.stop()


# --------------------------------------------------------------------------------------------------
# E5 — particionado × não particionado (poda de partições)
# --------------------------------------------------------------------------------------------------
def e5(repeticoes: int, **_) -> None:
    from pyspark.sql import functions as F

    spark = sessao_spark("bench-E5")
    try:
        np_path = f"{HDFS_TESTES}/e5/fato_nao_particionado"
        if not hdfs_existe(spark, np_path):
            log("E5: gravando a cópia não particionada (preparação, fora da medição)")
            # repartition(8) espalha as linhas de todos os anos pelos arquivos: sem isso, as estatísticas de
            # min/max do Parquet também podem podar e escondem o efeito do particionamento.
            spark.table("dw.fato_comparecimento").repartition(8).write.mode("overwrite").option("compression", "zstd").parquet(np_path)
        mb_part = hdfs_mb(spark, "hdfs://namenode:9000/datalake/gold/fato_comparecimento")
        mb_np = hdfs_mb(spark, np_path)
        fontes = {
            "parquet_particionado_ano": (lambda: spark.table("dw.fato_comparecimento"), mb_part),
            "parquet_nao_particionado": (lambda: spark.read.parquet(np_path), mb_np),
        }
        consultas = {
            "ano_2022": lambda df: df.filter(F.col("ano") == 2022),
            "sem_filtro": lambda df: df,
        }
        for formato, (abrir, mb) in fontes.items():
            for cnome, filtro in consultas.items():
                def acao(abrir=abrir, filtro=filtro) -> int:
                    d = filtro(abrir())
                    return len(d.groupBy("sk_local").agg(F.sum("qt_aptos"), F.sum("qt_abstencao")).collect())

                base = dict(experimento="E5", tecnologia="spark_cluster", formato=formato, fracao_dados=1.0, executores=4,
                            consulta=cnome, tamanho_mb=mb)
                _rodar_spark(base, spark, acao, repeticoes, observacao="soma de aptos e abstenção por município (sk_local)")
    finally:
        spark.stop()


# --------------------------------------------------------------------------------------------------
# E7 — broadcast × sort-merge join
# --------------------------------------------------------------------------------------------------
def e7(repeticoes: int, **_) -> None:
    from pyspark.sql import functions as F

    spark = sessao_spark("bench-E7", conf={"spark.sql.adaptive.enabled": "false"})
    variantes = {"broadcast_hash": (10 * 1024 * 1024, "BroadcastHashJoin"), "sort_merge": (-1, "SortMergeJoin")}
    try:
        for nome, (limite, operador) in variantes.items():
            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(limite))

            def consulta():
                fato = spark.table("dw.fato_comparecimento")
                dim = spark.table("dw.dim_local")
                return (fato.join(dim, "sk_local").groupBy("nm_regiao", "ano")
                        .agg(F.sum("qt_abstencao").alias("abst"), F.sum("qt_aptos").alias("aptos")))

            plano = consulta()._jdf.queryExecution().executedPlan().toString()
            if operador not in plano:
                raise RuntimeError(f"E7 {nome}: o plano não usa {operador}")
            log(f"E7 {nome}: plano confirmado ({operador})")
            base = dict(experimento="E7", tecnologia="spark_cluster", formato="parquet", fracao_dados=1.0, executores=4, consulta=nome)
            _rodar_spark(base, spark, lambda: len(consulta().collect()), repeticoes,
                         observacao=f"fato_comparecimento ⋈ dim_local, soma por região × ano; autoBroadcastJoinThreshold={limite}; AQE desligado")
    finally:
        spark.stop()


# --------------------------------------------------------------------------------------------------
# E8 — cache
# --------------------------------------------------------------------------------------------------
def e8(repeticoes: int, **_) -> None:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    spark = sessao_spark("bench-E8")
    try:
        projecao = spark.table("dw.fato_comparecimento").select("ano", "sk_local", "qt_aptos", "qt_abstencao")
        for nome, com_cache in (("sem_cache", False), ("com_cache", True)):
            spark.catalog.clearCache()
            df = projecao.persist(StorageLevel.MEMORY_AND_DISK) if com_cache else projecao

            def acao(df=df) -> int:
                return len(df.groupBy("ano").agg(F.sum("qt_aptos"), F.sum("qt_abstencao")).collect())

            def extras_cache(m, i, met=None):
                return {}

            base = dict(experimento="E8", tecnologia="spark_cluster", formato="parquet", fracao_dados=1.0, executores=4, consulta=nome)
            obs = "soma por ano de 4 colunas da fato; " + ("persist MEMORY_AND_DISK: a execução fria também materializa o cache" if com_cache else "sem persist")
            # o teste é sobre cache: não limpa entre as execuções
            _rodar_spark(base, spark, acao, repeticoes, limpar=False, observacao=obs)
            if com_cache:
                try:
                    rdds = json.loads(urllib.request.urlopen(MetricasSpark(spark).base + "/storage/rdd", timeout=30).read())
                    uso = sum(r.get("memoryUsed", 0) for r in rdds) / 1e6
                    disco = sum(r.get("diskUsed", 0) for r in rdds) / 1e6
                    log(f"E8 cache: {uso:.0f} MB em memória, {disco:.0f} MB em disco")
                except Exception as e:  # noqa: BLE001 - informação auxiliar
                    log(f"E8: não consegui ler /storage/rdd: {e}")
            spark.catalog.clearCache()
    finally:
        spark.stop()


# --------------------------------------------------------------------------------------------------
# E1 — Bronze → agregado em frações 0,1 / 0,25 / 0,5 / 1,0 (pandas, DuckDB, Spark local, Spark cluster)
# --------------------------------------------------------------------------------------------------
SAIDAS = PASTA_DADOS / "saida"


def _obs_fracao(arquivos: list[Path]) -> str:
    return f"{len(arquivos)} arquivos, {round(sum(a.stat().st_size for a in arquivos) / 1e6)} MB de CSV"


def e1(repeticoes: int, tecnologias: list[str] | None = None, fracoes: list[float] | None = None, **_) -> None:
    tecnologias = tecnologias or ["pandas", "duckdb", "spark_local", "spark_cluster"]
    fracoes = fracoes or list(cargas.FRACOES)
    hw_host = hardware()
    for tec in tecnologias:
        if tec in ("pandas", "duckdb"):
            funcao = cargas.carga_pandas if tec == "pandas" else cargas.carga_duckdb
            for fr in fracoes:
                arquivos = cargas.arquivos_da_fracao(fr)
                destino = SAIDAS / f"{tec}_{fr}.parquet"
                # o teto de memória é 90% da RAM que o Windows tem disponível agora (no máximo LIMITE_MEM_HOST_MB):
                # passar disso empurraria o sistema para o swap e a execução viraria um estouro de tempo
                import psutil

                disponivel_mb = psutil.virtual_memory().available / 2**20
                limite = min(LIMITE_MEM_HOST_MB, int(0.9 * disponivel_mb))
                base = dict(experimento="E1", tecnologia=tec, formato="csv", fracao_dados=fr, executores=1, consulta="carga_referencia",
                            observacao=f"{_obs_fracao(arquivos)}; host Windows com os serviços Spark/HDFS parados; RAM disponível {disponivel_mb:.0f} MB; limite de RSS {limite} MB")
                rodar_config(base, functools.partial(funcao, arquivos, destino), repeticoes, hw=hw_host, isolado=True,
                             limite_mem_mb=limite,
                             extras=lambda m, i, d=destino: {"tamanho_mb": round(d.stat().st_size / 1e6, 3)} if d.exists() else {})
        else:
            local = tec == "spark_local"
            if local:
                spark = sessao_spark("bench-E1-local", master="local[4]",
                                     conf={"spark.driver.memory": "3g", "spark.ui.enabled": "true", "spark.sql.shuffle.partitions": "8",
                                           "spark.hadoop.fs.defaultFS": HDFS})
                conf, execs, hw = "local[4], driver 3g (HDFS como fonte)", 4, hw_spark("Spark 3.5.5 local[4], driver 3g")
            else:
                spark = sessao_spark("bench-E1-cluster")
                conf, execs, hw = "YARN, 4 executores", 4, hw_spark()
            try:
                for fr in fracoes:
                    arquivos = cargas.arquivos_da_fracao(fr)
                    destino = f"{HDFS_TESTES}/e1/{tec}_{fr}"
                    base = dict(experimento="E1", tecnologia=tec, formato="csv", fracao_dados=fr, executores=execs, consulta="carga_referencia")

                    def extras_tamanho(destino=destino):
                        return hdfs_mb(spark, destino)

                    met = MetricasSpark(spark)
                    ext = extras_spark(met, com_entrada=False)
                    rodar_config(
                        dict(base, observacao=f"{_obs_fracao(arquivos)}; {conf}; leitura do HDFS"),
                        functools.partial(cargas.carga_spark, spark, caminhos_hdfs(arquivos), destino), repeticoes, hw=hw, isolado=False,
                        cancelar=_spark_cancelar(spark), antes=antes_spark(spark, met),
                        extras=lambda m, i, ext=ext, destino=destino: {**ext(m, i), "tamanho_mb": hdfs_mb(spark, destino)},
                    )
            finally:
                spark.stop()


def verificar_e1(fracao: float = 0.1) -> dict:
    """Confere que pandas, DuckDB e Spark dão o mesmo resultado numa fração pequena (no contêiner, que vê o /repo)."""
    import pandas as pd

    arquivos = cargas.arquivos_da_fracao(fracao)
    pasta = PASTA_DADOS / "verificacao"
    pasta.mkdir(parents=True, exist_ok=True)
    cargas.carga_pandas(arquivos, pasta / "pandas.parquet")
    cargas.carga_duckdb(arquivos, pasta / "duckdb.parquet")
    spark = sessao_spark("bench-E1-verificacao", master="local[4]", conf={"spark.driver.memory": "3g", "spark.hadoop.fs.defaultFS": HDFS})
    try:
        cargas.carga_spark(spark, caminhos_hdfs(arquivos), f"{HDFS_TESTES}/e1/verificacao")
        sp = spark.read.parquet(f"{HDFS_TESTES}/e1/verificacao").toPandas()
    finally:
        hdfs_rm(spark, f"{HDFS_TESTES}/e1/verificacao")
        spark.stop()
    chaves = ["ano", "sg_uf", "faixa_etaria"]
    ref = pd.read_parquet(pasta / "pandas.parquet").sort_values(chaves).reset_index(drop=True)
    resultado = {}
    for nome, df in (("duckdb", pd.read_parquet(pasta / "duckdb.parquet")), ("spark", sp[cargas.COLUNAS_SAIDA])):
        df = df.sort_values(chaves).reset_index(drop=True)
        try:
            pd.testing.assert_frame_equal(ref, df, check_dtype=False)
            resultado[nome] = "igual"
        except AssertionError as e:
            resultado[nome] = f"DIFERENTE: {str(e)[:200]}"
    resultado["linhas"] = len(ref)
    resultado["qt_aptos"] = int(ref["qt_aptos"].sum())
    log(f"verificação E1 (fração {fracao}, {len(arquivos)} arquivos): {resultado}")
    return resultado


def verificar_saidas_e1() -> dict:
    """Compara, fração a fração, os Parquets que as quatro tecnologias gravaram no E1 (DuckDB é a referência)."""
    import pandas as pd

    spark = sessao_spark("bench-E1-saidas", master="local[2]", conf={"spark.driver.memory": "2g", "spark.hadoop.fs.defaultFS": HDFS})
    chaves = ["ano", "sg_uf", "faixa_etaria"]
    resultado: dict = {}
    try:
        for fr in cargas.FRACOES:
            ref = pd.read_parquet(SAIDAS / f"duckdb_{fr}.parquet").sort_values(chaves).reset_index(drop=True)
            fonte = {}
            if (SAIDAS / f"pandas_{fr}.parquet").exists():
                fonte["pandas"] = pd.read_parquet(SAIDAS / f"pandas_{fr}.parquet")
            for tec in ("spark_local", "spark_cluster"):
                caminho = f"{HDFS_TESTES}/e1/{tec}_{fr}"
                if hdfs_existe(spark, caminho):
                    fonte[tec] = spark.read.parquet(caminho).toPandas()[cargas.COLUNAS_SAIDA]
            linha = {"linhas": len(ref), "qt_aptos": int(ref["qt_aptos"].sum())}
            for nome, df in fonte.items():
                df = df.sort_values(chaves).reset_index(drop=True)
                try:
                    pd.testing.assert_frame_equal(ref, df, check_dtype=False)
                    linha[nome] = "igual"
                except AssertionError as e:
                    linha[nome] = f"DIFERENTE: {str(e)[:160]}"
            resultado[fr] = linha
            log(f"verificação das saídas do E1, fração {fr}: {linha}")
    finally:
        spark.stop()
    return resultado


# --------------------------------------------------------------------------------------------------
# E3 — speedup com 1 a 4 executores (a carga de referência na fração 0,25)
# --------------------------------------------------------------------------------------------------
def e3(repeticoes: int, fracoes: list[float] | None = None, **_) -> None:
    fracao = fracoes[0] if fracoes else 0.25
    arquivos = cargas.arquivos_da_fracao(fracao)
    for n in (1, 2, 3, 4):
        spark = sessao_spark(f"bench-E3-{n}", executores=n)  # sessão nova: o número de executores só vale na criação
        try:
            destino = f"{HDFS_TESTES}/e3/exec{n}"
            base = dict(experimento="E3", tecnologia="spark_cluster", formato="csv", fracao_dados=fracao, executores=n, consulta="carga_referencia")
            met = MetricasSpark(spark)
            ext = extras_spark(met, com_entrada=False)
            rodar_config(
                dict(base, observacao=f"{_obs_fracao(arquivos)}; {n} executor(es) de 1 núcleo, 1g + 256m"),
                functools.partial(cargas.carga_spark, spark, caminhos_hdfs(arquivos), destino), repeticoes,
                hw=hw_spark(f"Spark 3.5.5 no YARN com {n} executor(es) de 1 núcleo, 1g + 256m de overhead; driver 1500m"),
                isolado=False, cancelar=_spark_cancelar(spark), antes=antes_spark(spark, met), extras=ext,
            )
        finally:
            spark.stop()


# --------------------------------------------------------------------------------------------------
# E6 — Silver × Gold × agregadas (a mesma pergunta em três camadas)
# --------------------------------------------------------------------------------------------------
def e6(repeticoes: int, **_) -> None:
    from pyspark.sql import functions as F

    spark = sessao_spark("bench-E6")
    try:
        def silver():
            return (spark.read.parquet(HDFS_SILVER).filter(F.col("nr_turno") == 1).groupBy("ano", "sg_uf")
                    .agg(F.sum("qt_aptos").alias("aptos"), F.sum("qt_abstencao").alias("abst")))

        def gold():
            f = spark.table("dw.fato_comparecimento")
            t = spark.table("dw.dim_tempo").filter(F.col("nr_turno") == 1).select("sk_tempo")
            loc = spark.table("dw.dim_local").select("sk_local", "sg_uf")
            return (f.join(t, "sk_tempo").join(loc, "sk_local").groupBy("ano", "sg_uf")
                    .agg(F.sum("qt_aptos").alias("aptos"), F.sum("qt_abstencao").alias("abst")))

        def agregada():
            return (spark.table("dw.agg_uf_eleicao_turno").filter(F.col("nr_turno") == 1)
                    .select("ano", "sg_uf", F.col("qt_aptos").alias("aptos"), F.col("qt_abstencao").alias("abst")))

        fontes = {
            "silver": (silver, f"{HDFS_SILVER}"),
            "gold": (gold, f"{HDFS}/datalake/gold/fato_comparecimento"),
            "agregada": (agregada, f"{HDFS}/datalake/gold/agg_uf_eleicao_turno"),
        }
        totais = {}
        for nome, (fn, caminho) in fontes.items():
            d = fn().groupBy().agg(F.sum("aptos"), F.sum("abst")).first()
            totais[nome] = (int(d[0]), int(d[1]))
        log(f"E6 conferência dos totais por camada (aptos, abstenção): {totais}")
        for nome, (fn, caminho) in fontes.items():
            base = dict(experimento="E6", tecnologia="spark_cluster", formato=nome, fracao_dados=1.0, executores=4,
                        consulta="taxa_uf_ano_turno1", tamanho_mb=hdfs_mb(spark, caminho))
            _rodar_spark(base, spark, lambda fn=fn: len(fn().collect()),
                         repeticoes, observacao=f"tamanho_mb é o da fonte lida (uma réplica); totais conferidos: {totais[nome]}")
    finally:
        spark.stop()


EXPERIMENTOS: dict[str, Callable] = {"E1": e1, "E2": e2, "E3": e3, "E4": e4, "E5": e5, "E6": e6, "E7": e7, "E8": e8}


def rodar(exp: str, repeticoes: int = 5, **kw) -> None:
    """Roda o experimento `exp` ("E1" … "E12"): 1 execução fria + `repeticoes` quentes por configuração."""
    exp = exp.upper()
    if exp in ("E9", "E10", "E11", "E12"):
        from benchmarks import nuvem  # só importa aqui: precisa de psycopg e pymongo, não do Spark

        funcao = nuvem.EXPERIMENTOS[exp]
    elif exp in EXPERIMENTOS:
        funcao = EXPERIMENTOS[exp]
    else:
        raise ValueError(f"experimento desconhecido: {exp}; válidos: E1 … E12")
    log(f"=== {exp}: início ({repeticoes} repetições quentes por configuração) ===")
    funcao(repeticoes, **kw)
    log(f"=== {exp}: fim ===")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Roda um experimento do benchmark e acrescenta a benchmarks/resultados.csv")
    p.add_argument("experimento", help="E1 … E12, ou 'verificar-e1'")
    p.add_argument("--repeticoes", type=int, default=5)
    p.add_argument("--tecnologias", help="E1/E9–E10: lista separada por vírgula")
    p.add_argument("--conjunto", choices=["todas", "agregadas", "seletivas"], help="E11: quais consultas medir (padrão: todas)")
    p.add_argument("--fracoes", help="E1: lista separada por vírgula (padrão 0.1,0.25,0.5,1.0)")
    args = p.parse_args(argv)
    if args.experimento == "verificar-e1":
        verificar_e1()
        return
    if args.experimento == "verificar-saidas-e1":
        verificar_saidas_e1()
        return
    kw: dict = {}
    if args.tecnologias:
        kw["tecnologias"] = args.tecnologias.split(",")
    if args.conjunto:
        kw["conjunto"] = args.conjunto
    if args.fracoes:
        kw["fracoes"] = [float(x) for x in args.fracoes.split(",")]
    rodar(args.experimento, args.repeticoes, **kw)


if __name__ == "__main__":
    main()

"""Recorte estratificado da fato e exportação da camada de serviço (ADR 0001).

`selecionar` sorteia, de forma determinística, uma fração das células da fato. `exportar` grava o
recorte no catálogo (`dw.fato_recorte`, Parquet no HDFS) e, em Parquet local, o recorte mais as
dimensões, `ibge_municipio_ano` e as agregadas COPIADAS da Gold completa. As cargas no Supabase e no
MongoDB Atlas (Tasks 6 e 7) leem exatamente essa pasta, então os dois bancos recebem a mesma amostra.

Só funções nativas do Spark (`xxhash64`, `pmod`); nenhuma UDF Python.

Execução no cluster:
    docker compose exec -T jupyter python /repo/warehouse/recorte.py --fracao 0.02
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

if __package__ in (None, ""):  # execução direta: python /repo/warehouse/recorte.py
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from warehouse.gold import HDFS_GOLD, _gravar

SEMENTE = 42
MODULO = 1_000_000
PASTA_SERVICO = Path("/repo/data/gold/servico")

# Chave natural completa da fato: o grão da célula de perfil. `sk_tempo` já é (ano, turno). As chaves
# substitutas saem de `row_number()` pela chave natural (ver `warehouse/gold.py`), então são as mesmas a
# cada reconstrução da Gold sobre a mesma Silver; `nr_zona` é a dimensão degenerada.
CHAVE_NATURAL = ["sk_tempo", "sk_local", "nr_zona", "sk_faixa_etaria", "sk_escolaridade", "sk_perfil"]

DIMENSOES = [
    "dim_tempo",
    "dim_local",
    "dim_faixa_etaria",
    "dim_escolaridade",
    "dim_perfil_demografico",
]
AGREGADAS = ["agg_uf_eleicao_turno", "agg_municipio_eleicao_turno", "agg_perfil_eleicao"]
# Ordem da carga: dimensões, IBGE, fato e agregadas.
TABELAS_SERVICO = [*DIMENSOES, "ibge_municipio_ano", "fato_recorte", *AGREGADAS]

_TIPOS_ARROW = {
    "tinyint": pa.int16(),  # o Postgres não tem tinyint: vira smallint
    "smallint": pa.int16(),
    "int": pa.int32(),
    "bigint": pa.int64(),
    "double": pa.float64(),
    "boolean": pa.bool_(),
    "string": pa.string(),
    "date": pa.date32(),
}


def selecionar(fato: DataFrame, fracao: float, semente: int = SEMENTE) -> DataFrame:
    """Mantém as linhas em que `pmod(xxhash64(semente, chave natural), 1_000_000) < fracao * 1_000_000`.

    A decisão de cada linha depende só da semente e da sua chave natural, não da ordem nem do
    particionamento da entrada, então duas chamadas dão o mesmo conjunto. Como o hash é uniforme, cada
    estrato eleição × turno × UF entra com a mesma fração (a menos do erro binomial). Fração maior
    inclui a menor. A chave só tem colunas que a Gold nunca deixa nulas, menos `nr_zona`, que vira -1
    quando nula para o hash ficar explícito.
    """
    if not 0 < fracao <= 1:
        raise ValueError(f"fração fora de (0, 1]: {fracao}")
    colunas = [F.coalesce(F.col(c), F.lit(-1)) if c == "nr_zona" else F.col(c) for c in CHAVE_NATURAL]
    hash_chave = F.pmod(F.xxhash64(F.lit(semente), *colunas), F.lit(MODULO))
    limite = round(fracao * MODULO)
    return fato.where(hash_chave < F.lit(limite))


def _esquema_arrow(df: DataFrame) -> pa.Schema:
    return pa.schema([pa.field(nome, _TIPOS_ARROW[tipo], nullable=True) for nome, tipo in df.dtypes])


def _para_arrow(df: DataFrame, esquema: pa.Schema) -> pa.Table:
    return pa.Table.from_pandas(df.toPandas(), schema=esquema, preserve_index=False)


def _gravar_parquet_local(df: DataFrame, caminho: Path, repartir_por: str | None = None) -> int:
    """Traz `df` ao driver e grava um Parquet local (zstd); devolve o número de linhas.

    O driver roda no contêiner `jupyter`, e `/repo/data` é a pasta do host. Sem `repartir_por`, vai
    tudo de uma vez (tabelas pequenas); com ele, uma passada por valor da coluna (por exemplo, o ano
    da fato), para limitar a memória do driver.
    """
    esquema = _esquema_arrow(df)
    caminho.parent.mkdir(parents=True, exist_ok=True)
    linhas = 0
    with pq.ParquetWriter(caminho, esquema, compression="zstd") as escritor:
        if repartir_por is None:
            partes = [df]
        else:
            valores = sorted(r[0] for r in df.select(repartir_por).distinct().collect())
            partes = [df.where(F.col(repartir_por) == v) for v in valores]
        for parte in partes:
            tabela = _para_arrow(parte, esquema)
            escritor.write_table(tabela)
            linhas += tabela.num_rows
    return linhas


def exportar(
    spark: SparkSession,
    fracao: float,
    *,
    banco: str = "dw",
    destino: str = HDFS_GOLD,
    pasta: Path = PASTA_SERVICO,
    semente: int = SEMENTE,
) -> None:
    """Grava `dw.fato_recorte` no catálogo e os Parquets de `pasta` que as cargas na nuvem leem.

    As dimensões, `ibge_municipio_ano` e as agregadas são copiadas da Gold completa, nunca recalculadas
    sobre a amostra: as chaves substitutas só valem para os mesmos dados, e as agregadas são os números
    oficiais do painel. Escreve também `manifesto.json` com a fração, a semente e as linhas por tabela.
    """
    t0 = time.perf_counter()
    amostra = selecionar(spark.table(f"{banco}.fato_comparecimento"), fracao, semente).coalesce(8)
    _gravar(amostra, banco, "fato_recorte", destino)

    pasta = Path(pasta)
    pasta.mkdir(parents=True, exist_ok=True)
    linhas: dict[str, int] = {}
    for tabela in TABELAS_SERVICO:
        df = spark.table(f"{banco}.{tabela}")
        por = "ano" if tabela == "fato_recorte" else None
        linhas[tabela] = _gravar_parquet_local(df, pasta / f"{tabela}.parquet", por)
        print(f"[recorte] {tabela}: {linhas[tabela]:,} linhas", flush=True)

    total_fato = spark.table(f"{banco}.fato_comparecimento").count()
    manifesto = {
        "fracao": fracao,
        "semente": semente,
        "chave_natural": CHAVE_NATURAL,
        "linhas_fato_completa": total_fato,
        "linhas": linhas,
        "fracao_obtida": linhas["fato_recorte"] / total_fato,
        "segundos": round(time.perf_counter() - t0, 1),
    }
    (pasta / "manifesto.json").write_text(json.dumps(manifesto, indent=2, ensure_ascii=False), encoding="utf-8")
    print(
        f"[recorte] fração pedida {fracao}, obtida {manifesto['fracao_obtida']:.5f} "
        f"em {manifesto['segundos']} s",
        flush=True,
    )


def main(argv: list[str] | None = None) -> None:
    from spark.sessao import criar_sessao

    p = argparse.ArgumentParser(description="Sorteia o recorte estratificado e exporta a camada de serviço")
    p.add_argument("--fracao", type=float, required=True)
    p.add_argument("--semente", type=int, default=SEMENTE)
    p.add_argument("--banco", default="dw")
    p.add_argument("--pasta", default=str(PASTA_SERVICO))
    p.add_argument("--master", default="yarn")
    args = p.parse_args(argv)
    spark = criar_sessao("recorte-servico", master=args.master)
    try:
        exportar(spark, args.fracao, banco=args.banco, pasta=Path(args.pasta), semente=args.semente)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

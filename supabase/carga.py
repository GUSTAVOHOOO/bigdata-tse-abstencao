"""Carga do recorte estratificado e das tabelas da Gold no Supabase (esquema `dw`).

Lê os Parquets de `data/gold/servico/` (gravados por `warehouse/recorte.py`) e carrega por COPY, na
ordem: `schema.sql`, dimensões, `ibge_municipio_ano`, fato e agregadas, e por fim `indices.sql`. A
carga é idempotente. O `etl_carga` é dono do esquema, mas não pode apagar o esquema inteiro de uma vez, então
cada tabela é apagada com `drop table if exists dw.<t> cascade`.

Credenciais: `SUPABASE_DB_URL` (usuário `etl_carga`) vem do `.env`; nada disso é impresso.

Uso: .venv/Scripts/python.exe -m supabase.carga
"""
from __future__ import annotations

import io
import os
import sys
import time
from pathlib import Path

import pandas as pd
import psycopg
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
from dotenv import load_dotenv

AQUI = Path(__file__).resolve().parent
RAIZ = AQUI.parent
ESQUEMA = "dw"
LEITURA = "painel_leitura"
LOTE_LINHAS = 200_000

# Ordem da carga (dimensões antes da fato, por causa das chaves estrangeiras).
TABELAS = [
    "dim_tempo",
    "dim_local",
    "dim_faixa_etaria",
    "dim_escolaridade",
    "dim_perfil_demografico",
    "ibge_municipio_ano",
    "fato_recorte",
    "agg_uf_eleicao_turno",
    "agg_municipio_eleicao_turno",
    "agg_perfil_eleicao",
]


def _url(url: str | None) -> str:
    if url:
        return url
    load_dotenv(RAIZ / ".env")
    return os.environ["SUPABASE_DB_URL"]


def _copiar(conn: psycopg.Connection, tabela: str, arquivo: Path) -> int:
    """COPY do Parquet para `dw.<tabela>` em lotes; devolve as linhas lidas do arquivo.

    Cada lote vira CSV na memória (pyarrow escreve nulo como campo vazio, que o COPY lê como NULL, e
    booleano como true/false, que o Postgres aceita).
    """
    leitor = pq.ParquetFile(arquivo)
    colunas = ", ".join(leitor.schema_arrow.names)
    opcoes = pacsv.WriteOptions(include_header=False)
    linhas = 0
    with conn.cursor() as cur, cur.copy(f"copy {ESQUEMA}.{tabela} ({colunas}) from stdin (format csv)") as copia:
        for lote in leitor.iter_batches(batch_size=LOTE_LINHAS):
            buffer = io.BytesIO()
            pacsv.write_csv(lote, buffer, write_options=opcoes)
            copia.write(buffer.getvalue())
            linhas += lote.num_rows
    return linhas


def _executar_arquivo(conn: psycopg.Connection, nome: str) -> None:
    conn.execute((AQUI / nome).read_text(encoding="utf-8"))


def carregar(pasta: Path = Path("data/gold/servico"), url: str | None = None) -> dict[str, float]:
    """Recria o esquema `dw` tabela a tabela e carrega os Parquets; devolve segundos por etapa.

    As chaves do dicionário são as dez tabelas (tempo do COPY, com a conferência da contagem), mais
    `schema` (apagar e criar as tabelas), `indices`, `permissoes` (GRANT e ANALYZE).
    """
    pasta = Path(pasta)
    if not pasta.is_absolute() and not pasta.exists():
        pasta = RAIZ / pasta
    faltam = [t for t in TABELAS if not (pasta / f"{t}.parquet").exists()]
    if faltam:
        raise FileNotFoundError(f"Parquets ausentes em {pasta}: {faltam}")

    tempos: dict[str, float] = {}
    with psycopg.connect(_url(url), autocommit=True) as conn:
        t = time.perf_counter()
        for tabela in reversed(TABELAS):  # a fato primeiro, as dimensões por último
            conn.execute(f"drop table if exists {ESQUEMA}.{tabela} cascade")
        _executar_arquivo(conn, "schema.sql")
        tempos["schema"] = time.perf_counter() - t

        for tabela in TABELAS:
            t = time.perf_counter()
            esperado = pq.ParquetFile(pasta / f"{tabela}.parquet").metadata.num_rows
            copiado = _copiar(conn, tabela, pasta / f"{tabela}.parquet")
            no_banco = conn.execute(f"select count(*) from {ESQUEMA}.{tabela}").fetchone()[0]
            if not (esperado == copiado == no_banco):
                raise RuntimeError(f"{tabela}: Parquet {esperado}, lote {copiado}, banco {no_banco}")
            tempos[tabela] = time.perf_counter() - t

        t = time.perf_counter()
        _executar_arquivo(conn, "indices.sql")
        tempos["indices"] = time.perf_counter() - t

        t = time.perf_counter()
        conn.execute(f"grant usage on schema {ESQUEMA} to {LEITURA}")
        conn.execute(f"grant select on all tables in schema {ESQUEMA} to {LEITURA}")
        for tabela in TABELAS:
            conn.execute(f"analyze {ESQUEMA}.{tabela}")
        tempos["permissoes"] = time.perf_counter() - t
    return tempos


def tamanhos(url: str | None = None) -> pd.DataFrame:
    """Tamanho de cada tabela do `dw` (`pg_total_relation_size`) e o do banco (`pg_database_size`)."""
    with psycopg.connect(_url(url), autocommit=True) as conn:
        linhas = []
        for tabela in TABELAS:
            n, total, dados, indices = conn.execute(
                f"""select (select count(*) from {ESQUEMA}.{tabela}),
                           pg_total_relation_size('{ESQUEMA}.{tabela}'),
                           pg_relation_size('{ESQUEMA}.{tabela}'),
                           pg_indexes_size('{ESQUEMA}.{tabela}')"""
            ).fetchone()
            linhas.append((tabela, n, total, dados, indices))
        banco = conn.execute("select pg_database_size(current_database())").fetchone()[0]
    linhas.append(("(banco inteiro)", None, banco, None, None))
    df = pd.DataFrame(linhas, columns=["tabela", "linhas", "bytes_total", "bytes_dados", "bytes_indices"])
    df = df.astype({"linhas": "Int64", "bytes_total": "Int64", "bytes_dados": "Int64", "bytes_indices": "Int64"})
    df["mb_total"] = (df["bytes_total"] / 1e6).round(2)
    return df


def main() -> None:
    pasta = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("data/gold/servico")
    tempos = carregar(pasta)
    for etapa, segundos in tempos.items():
        print(f"[carga] {etapa}: {segundos:.1f} s", flush=True)
    df = tamanhos()
    destino = AQUI / "tamanho.csv"
    df.to_csv(destino, index=False)
    print(df.to_string(index=False))
    print(f"[carga] tamanhos gravados em {destino.relative_to(RAIZ)}")


if __name__ == "__main__":
    main()

"""Executa C1–C10 (`supabase/consultas.sql`) no Supabase e grava os planos `EXPLAIN (ANALYZE, BUFFERS)`.

Uso:
    .venv/Scripts/python.exe -m supabase.consultas            # roda as dez, conta as linhas e grava C1, C5, C7
    .venv/Scripts/python.exe -m supabase.consultas --leitura  # as dez com o usuário somente leitura
As credenciais vêm do `.env` e nunca são impressas.
"""
from __future__ import annotations

import argparse
import os
import re
import time
from pathlib import Path

import pandas as pd
import psycopg
from dotenv import load_dotenv

AQUI = Path(__file__).resolve().parent
RAIZ = AQUI.parent
_CABECALHO = re.compile(r"^--\s*(C\d+)\b", re.MULTILINE)
PLANOS = ("C1", "C5", "C7")


def carregar(caminho: Path = AQUI / "consultas.sql") -> dict[str, str]:
    """`{"C1": sql, ..., "C10": sql}` na ordem do arquivo, sem o `;` final (mesma regra do Spark)."""
    texto = Path(caminho).read_text(encoding="utf-8")
    marcas = list(_CABECALHO.finditer(texto))
    return {
        m.group(1): texto[m.start() : (marcas[i + 1].start() if i + 1 < len(marcas) else len(texto))]
        .strip()
        .rstrip(";")
        .strip()
        for i, m in enumerate(marcas)
    }


def executar(url: str | None = None, usuario: str = "SUPABASE_DB_URL") -> dict[str, pd.DataFrame]:
    """Roda as dez consultas e devolve `{"C1": DataFrame}`. `usuario` é a variável do `.env` com a URL."""
    load_dotenv(RAIZ / ".env")
    resultados: dict[str, pd.DataFrame] = {}
    with psycopg.connect(url or os.environ[usuario], autocommit=True) as conn:
        for cid, sql in carregar().items():
            cur = conn.execute(sql)
            resultados[cid] = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
    return resultados


def gravar_planos(pasta: Path = AQUI / "explain", ids: tuple[str, ...] = PLANOS) -> None:
    load_dotenv(RAIZ / ".env")
    pasta.mkdir(parents=True, exist_ok=True)
    with psycopg.connect(os.environ["SUPABASE_DB_URL"], autocommit=True) as conn:
        for cid, sql in carregar().items():
            if cid not in ids:
                continue
            plano = conn.execute(f"explain (analyze, buffers) {sql}").fetchall()
            (pasta / f"{cid}.txt").write_text("\n".join(linha[0] for linha in plano) + "\n", encoding="utf-8")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--leitura", action="store_true", help="roda as dez com SUPABASE_DB_URL_LEITURA")
    args = p.parse_args()
    load_dotenv(RAIZ / ".env")
    chave = "SUPABASE_DB_URL_LEITURA" if args.leitura else "SUPABASE_DB_URL"
    with psycopg.connect(os.environ[chave], autocommit=True) as conn:
        for cid, sql in carregar().items():
            t = time.perf_counter()
            n = len(conn.execute(sql).fetchall())
            print(f"{cid}: {n:,} linhas em {time.perf_counter() - t:.2f} s", flush=True)
    if not args.leitura:
        gravar_planos()
        print(f"planos gravados em {(AQUI / 'explain').relative_to(RAIZ)}")


if __name__ == "__main__":
    main()

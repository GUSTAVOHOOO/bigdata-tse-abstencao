"""As dez consultas analíticas da Gold (C1–C10), escritas em `warehouse/consultas.sql`.

Cada bloco do arquivo começa numa linha `-- C1` … `-- C10`. As consultas citam a fato como
`dw.fato_comparecimento`; `executar(spark, fato=...)` troca esse nome para rodar o mesmo SQL em
outra tabela ou view (por exemplo, o recorte amostral da Task 6). As dimensões continuam em `dw`.
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import pandas as pd

if __package__ in (None, ""):  # execução direta: python /repo/warehouse/consultas.py
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config import REPORTS

CAMINHO_PADRAO = "warehouse/consultas.sql"
FATO_LITERAL = "dw.fato_comparecimento"
_CABECALHO = re.compile(r"^--\s*(C\d+)\b", re.MULTILINE)


def carregar(caminho: str = CAMINHO_PADRAO) -> dict[str, str]:
    """Lê o arquivo e devolve `{"C1": sql, ..., "C10": sql}` na ordem do arquivo, sem o `;` final."""
    destino = Path(caminho)
    if not destino.is_absolute() and not destino.exists():
        destino = Path(__file__).resolve().parent.parent / caminho
    texto = destino.read_text(encoding="utf-8")
    marcas = list(_CABECALHO.finditer(texto))
    consultas: dict[str, str] = {}
    for i, m in enumerate(marcas):
        fim = marcas[i + 1].start() if i + 1 < len(marcas) else len(texto)
        consultas[m.group(1)] = texto[m.start():fim].strip().rstrip(";").strip()
    return consultas


def gravar_csv(df: pd.DataFrame, caminho: Path) -> None:
    """Grava `df` em CSV (UTF-8, ponto decimal) sem transformar inteiros com nulos em decimais.

    O `toPandas()` devolve `float64` para uma coluna inteira que tem NULL (2014 vira `2014.0`).
    `convert_dtypes()` volta essas colunas para `Int64`, e o nulo sai como campo vazio.
    """
    df.convert_dtypes().to_csv(caminho, index=False, encoding="utf-8")


def executar(
    spark,
    fato: str = FATO_LITERAL,
    *,
    caminho: str = CAMINHO_PADRAO,
    saida: str | Path | None = None,
) -> dict[str, pd.DataFrame]:
    """Roda as dez consultas e devolve `{"C1": DataFrame pandas, ...}`.

    `fato` substitui `dw.fato_comparecimento` no SQL. Com `saida`, grava também `C01.csv` … `C10.csv`
    nessa pasta (UTF-8, vírgula decimal desligada: ponto).
    """
    resultados: dict[str, pd.DataFrame] = {}
    for cid, sql in carregar(caminho).items():
        resultados[cid] = spark.sql(sql.replace(FATO_LITERAL, fato)).toPandas()
    if saida is not None:
        pasta = Path(saida)
        pasta.mkdir(parents=True, exist_ok=True)
        for cid, df in resultados.items():
            gravar_csv(df, pasta / f"C{int(cid[1:]):02d}.csv")
    return resultados


def main(argv: list[str] | None = None) -> None:
    from spark.sessao import criar_sessao

    p = argparse.ArgumentParser(description="Executa C1–C10 sobre a Gold e grava os CSVs")
    p.add_argument("--fato", default=FATO_LITERAL)
    p.add_argument("--saida", default=str(REPORTS / "consultas_gold"))
    p.add_argument("--master", default="yarn")
    args = p.parse_args(argv)
    spark = criar_sessao("consultas-gold", master=args.master)
    try:
        for cid, df in executar(spark, fato=args.fato, saida=args.saida).items():
            print(f"{cid}: {len(df):,} linhas", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

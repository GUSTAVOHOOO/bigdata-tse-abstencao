"""Validação cruzada: as dez consultas dão os mesmos números no Spark, no Supabase e no MongoDB Atlas.

O Spark roda só dentro do contêiner `jupyter`; Supabase e Mongo rodam no host, com as credenciais do `.env`.
Por isso a validação tem duas fases, que se encontram em `data/validacao/spark/` (a pasta `data/**` não é
versionada):

    # 1) no contêiner: C1–C10 sobre dw.fato_recorte, um Parquet por consulta
    MSYS_NO_PATHCONV=1 docker compose exec -T jupyter python /repo/benchmarks/validar_consultas.py spark

    # 2) no host: lê os Parquets, roda as mesmas consultas no Supabase e no Mongo, compara e grava
    #    reports/validacao_consultas.csv (consulta, spark_vs_supabase, spark_vs_mongo, linhas)
    .venv/Scripts/python.exe -m benchmarks.validar_consultas host

`comparar(a, b, chaves, tol)` devolve a lista de divergências (vazia = iguais). Ela ignora a ordem das
linhas, alinha pelas `chaves`, compara inteiros de forma exata e decimais com tolerância absoluta `tol`,
e trata nulo (None, NaN, NA) dos dois lados como igual. Os tipos são normalizados antes: `numeric` do
Postgres (Decimal), `Int64` do pandas contra `float` com NaN, `Decimal128` do Mongo, datas contra
carimbos de tempo e texto contra categoria. Os arredondamentos de seis casas são feitos no próprio SQL e
no pipeline, por isso a tolerância pode ficar em 1e-9.
"""
from __future__ import annotations

import argparse
import math
import numbers
import os
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parent.parent
if __package__ in (None, ""):  # execução direta: python /repo/benchmarks/validar_consultas.py
    sys.path.insert(0, str(RAIZ))

PASTA_SPARK = RAIZ / "data" / "validacao" / "spark"
CSV_SAIDA = RAIZ / "reports" / "validacao_consultas.csv"
FATO_RECORTE = "dw.fato_recorte"
TOLERANCIA = 1e-9
MAX_EXEMPLOS = 3

# Chaves de alinhamento de cada consulta (as demais colunas são as medidas que se comparam).
CHAVES: dict[str, list[str]] = {
    "C1": ["ano", "nr_turno", "tipo_eleicao"],
    "C2": ["tipo_eleicao", "ano", "nr_turno"],
    "C3": ["ano", "nr_turno", "faixa_etaria_agrupada"],
    "C4": ["ano", "nr_turno", "cd_grau_escolaridade", "ds_grau_escolaridade"],
    "C5": ["ano", "nr_turno", "sg_uf"],
    "C6": ["ano", "nr_turno", "nm_regiao"],
    "C7": ["criterio", "ano", "nr_turno", "quintil"],
    "C8": ["ano", "nr_turno", "posicao"],
    "C9": ["ano", "sg_uf"],
    "C10": ["tipo_eleicao", "sg_uf", "ano", "nr_turno"],
}


# --------------------------------------------------------------------------------------------------
# Normalização de tipos
# --------------------------------------------------------------------------------------------------
def _escalar(x):
    """Um valor de célula sem a "marca" do tipo de origem: nulo vira None, Decimal128 vira Decimal."""
    if x is None or x is pd.NA or x is pd.NaT:
        return None
    if type(x).__name__ == "Decimal128":  # bson.Decimal128, sem importar o pymongo aqui
        x = x.to_decimal()
    if isinstance(x, np.generic):
        x = x.item()
    if isinstance(x, float) and math.isnan(x):
        return None
    if isinstance(x, Decimal) and x.is_nan():
        return None
    if isinstance(x, np.datetime64):
        x = pd.Timestamp(x)
    return x


def _e_data(x) -> bool:
    return isinstance(x, (datetime, date, pd.Timestamp))


def _e_numero(x) -> bool:
    return isinstance(x, (numbers.Real, Decimal)) and not isinstance(x, bool)


def _inteiro(x) -> bool:
    if isinstance(x, Decimal):
        return x == x.to_integral_value()
    if isinstance(x, float):
        return x.is_integer()
    return True


def _carimbo(x) -> pd.Timestamp:
    t = pd.Timestamp(x)
    return t.tz_convert("UTC").tz_localize(None) if t.tzinfo is not None else t


def _normalizar_par(sa: pd.Series, sb: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Põe as duas colunas no mesmo tipo: Int64, float64, boolean, datetime64[ns] ou texto (object)."""
    va = [_escalar(x) for x in sa.astype(object)]
    vb = [_escalar(x) for x in sb.astype(object)]
    todos = [x for x in va + vb if x is not None]
    if todos and all(isinstance(x, (bool, np.bool_)) for x in todos):
        dtype, conv = "boolean", bool
    elif todos and all(_e_numero(x) for x in todos):
        if all(_inteiro(x) for x in todos):  # inteiros (ou decimais sem fração): comparação exata
            dtype, conv = "Int64", lambda x: int(x)
        else:
            dtype, conv = "float64", lambda x: float(x)
    elif todos and all(_e_data(x) for x in todos):
        dtype, conv = "datetime64[ns]", _carimbo
    elif not todos:
        dtype, conv = "float64", float
    else:
        dtype, conv = "object", str
    saida = []
    for valores, original in ((va, sa), (vb, sb)):
        convertido = [None if x is None else conv(x) for x in valores]
        if dtype == "float64":
            s = pd.Series([np.nan if x is None else x for x in convertido], dtype="float64", index=original.index)
        elif dtype == "datetime64[ns]":
            s = pd.Series(pd.to_datetime(pd.Series(convertido, dtype="object")), index=original.index)
        else:
            s = pd.Series(convertido, dtype=dtype, index=original.index)
        saida.append(s)
    return saida[0], saida[1]


def _rotulo(chaves: list[str], valores) -> str:
    return ", ".join(f"{c}={'NULL' if pd.isna(v) else v}" for c, v in zip(chaves, valores))


# --------------------------------------------------------------------------------------------------
# Comparação
# --------------------------------------------------------------------------------------------------
def comparar(a: pd.DataFrame, b: pd.DataFrame, chaves: list[str], tol: float = TOLERANCIA) -> list[str]:
    """As divergências entre `a` e `b` (lista vazia = iguais).

    Ignora a ordem das linhas e alinha pelas `chaves`. Inteiros são comparados de forma exata, decimais com
    diferença absoluta máxima `tol`, e nulo dos dois lados é igual. Acusa coluna a mais ou a menos, linha
    faltante em `b`, linha extra em `b`, chave repetida e valor diferente.
    """
    a, b = a.reset_index(drop=True), b.reset_index(drop=True)  # o índice de quem chama não conta
    problemas: list[str] = []
    so_a = [c for c in a.columns if c not in b.columns]
    so_b = [c for c in b.columns if c not in a.columns]
    if so_a or so_b:
        problemas.append(f"colunas diferentes: só em a {so_a}, só em b {so_b}")
    ausentes = [c for c in chaves if c not in a.columns or c not in b.columns]
    if ausentes:
        problemas.append(f"chave ausente em um dos lados: {ausentes}")
        return problemas
    comuns = [c for c in a.columns if c in b.columns]
    medidas = [c for c in comuns if c not in chaves]

    na, nb = pd.DataFrame(index=a.index), pd.DataFrame(index=b.index)
    for c in comuns:
        na[c], nb[c] = _normalizar_par(a[c], b[c])
    repetidas = False
    for nome, df in (("a", na), ("b", nb)):
        n = int(df.duplicated(subset=chaves).sum())
        if n:
            repetidas = True
            problemas.append(f"{n} chave(s) repetida(s) em {nome}")
    if repetidas:  # com chave repetida o alinhamento não é único
        return problemas

    junto = na.merge(nb, on=chaves, how="outer", suffixes=("__a", "__b"), indicator="_lado")
    falta = junto[junto["_lado"] == "left_only"]
    extra = junto[junto["_lado"] == "right_only"]
    if len(falta):
        exemplos = "; ".join(_rotulo(chaves, r) for r in falta[chaves].head(MAX_EXEMPLOS).itertuples(index=False))
        problemas.append(f"{len(falta)} linha(s) faltante(s) em b (existem só em a), ex.: {exemplos}")
    if len(extra):
        exemplos = "; ".join(_rotulo(chaves, r) for r in extra[chaves].head(MAX_EXEMPLOS).itertuples(index=False))
        problemas.append(f"{len(extra)} linha(s) extra(s) em b (não existem em a), ex.: {exemplos}")

    ambos = junto[junto["_lado"] == "both"]
    for c in medidas:
        va, vb = ambos[f"{c}__a"], ambos[f"{c}__b"]
        nulo_a, nulo_b = va.isna(), vb.isna()
        if str(va.dtype) == "float64":
            diferente = (nulo_a != nulo_b) | (~nulo_a & ~nulo_b & ((va - vb).abs() > tol))
            maior = float((va - vb).abs()[~nulo_a & ~nulo_b].max()) if (~nulo_a & ~nulo_b).any() else 0.0
            detalhe = f", maior diferença {maior:.3g} (tol {tol:g})"
        else:
            diferente = (nulo_a != nulo_b) | (~nulo_a & ~nulo_b & (va != vb))
            detalhe = ""
        if diferente.any():
            quem = ambos[diferente]
            exemplos = "; ".join(
                f"[{_rotulo(chaves, [r[k] for k in chaves])}] a={r[f'{c}__a']} b={r[f'{c}__b']}"
                for _, r in quem.head(MAX_EXEMPLOS).iterrows()
            )
            problemas.append(f"coluna '{c}': {int(diferente.sum())} linha(s) diferem{detalhe}, ex.: {exemplos}")
    return problemas


# --------------------------------------------------------------------------------------------------
# Fases
# --------------------------------------------------------------------------------------------------
def fase_spark(pasta: Path = PASTA_SPARK, fato: str = FATO_RECORTE, master: str = "yarn") -> None:
    """No contêiner: roda C1–C10 do Spark sobre o recorte e grava `C01.parquet` … `C10.parquet`."""
    from spark.sessao import criar_sessao
    from warehouse.consultas import executar

    pasta.mkdir(parents=True, exist_ok=True)
    spark = criar_sessao("validacao-cruzada", master=master)
    try:
        for cid, df in executar(spark, fato=fato).items():
            destino = pasta / f"C{int(cid[1:]):02d}.parquet"
            df.to_parquet(destino, index=False)
            print(f"{cid}: {len(df):,} linhas -> {destino}", flush=True)
    finally:
        spark.stop()


def _ler_spark(pasta: Path) -> dict[str, pd.DataFrame]:
    return {cid: pd.read_parquet(pasta / f"C{int(cid[1:]):02d}.parquet") for cid in CHAVES}


def _resumo(problemas: list[str]) -> str:
    return "igual" if not problemas else f"DIFERENTE ({len(problemas)} divergência(s))"


def fase_host(pasta: Path = PASTA_SPARK, saida: Path = CSV_SAIDA, tol: float = TOLERANCIA, leitura: bool = True) -> int:
    """No host: compara Spark × Supabase (C1–C10) e Spark × Mongo (C1–C10), grava o CSV, devolve o nº de divergências."""
    from dotenv import load_dotenv
    from pymongo import MongoClient

    from mongodb import pipelines
    from supabase.consultas import executar as executar_supabase

    load_dotenv(RAIZ / ".env")
    spark = _ler_spark(pasta)
    sufixo = "_LEITURA" if leitura else ""
    supa = executar_supabase(url=os.environ[f"SUPABASE_DB_URL{sufixo}"])
    cliente = MongoClient(os.environ[f"MONGODB_URI{sufixo}"], serverSelectionTimeoutMS=20000)
    db = cliente[os.environ["MONGODB_DB"]]
    linhas, total = [], 0
    try:
        for cid, esperado in spark.items():
            p_supa = comparar(esperado, supa[cid], CHAVES[cid], tol)
            p_mongo = comparar(esperado, pipelines.executar(db, cid), CHAVES[cid], tol)
            total += len(p_supa) + len(p_mongo)
            linhas.append(
                {"consulta": cid, "spark_vs_supabase": _resumo(p_supa), "spark_vs_mongo": _resumo(p_mongo), "linhas": len(esperado)}
            )
            for lado, p in (("supabase", p_supa), ("mongo", p_mongo)):
                for texto in p:
                    print(f"{cid} spark × {lado}: {texto}", flush=True)
            print(f"{cid}: supabase {_resumo(p_supa)}, mongo {_resumo(p_mongo)}, {len(esperado)} linhas", flush=True)
    finally:
        cliente.close()
    saida.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(linhas).to_csv(saida, index=False, encoding="utf-8")
    print(f"gravado {saida.relative_to(RAIZ)}; divergências no total: {total}")
    return total


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="fase", required=True)
    s = sub.add_parser("spark", help="(contêiner) roda C1–C10 no Spark e grava os Parquets")
    s.add_argument("--fato", default=FATO_RECORTE)
    s.add_argument("--pasta", default=str(PASTA_SPARK))
    s.add_argument("--master", default="yarn")
    h = sub.add_parser("host", help="(host) compara com Supabase e Mongo e grava reports/validacao_consultas.csv")
    h.add_argument("--pasta", default=str(PASTA_SPARK))
    h.add_argument("--saida", default=str(CSV_SAIDA))
    h.add_argument("--tol", type=float, default=TOLERANCIA)
    h.add_argument("--escrita", action="store_true", help="usa os usuários de escrita em vez dos de leitura")
    args = p.parse_args(argv)
    if args.fase == "spark":
        fase_spark(Path(args.pasta), args.fato, args.master)
        return 0
    return 1 if fase_host(Path(args.pasta), Path(args.saida), args.tol, leitura=not args.escrita) else 0


if __name__ == "__main__":
    sys.exit(main())

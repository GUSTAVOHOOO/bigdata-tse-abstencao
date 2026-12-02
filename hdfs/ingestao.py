"""Ingestão da camada Bronze no HDFS com manifesto por ano e relatório de volume."""
import argparse
import json
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

if __package__ in (None, ""):  # execução direta: python /repo/hdfs/ingestao.py
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.coleta import _contar
from src.config import ANOS, BRONZE, REPORTS, TSE_BRONZE, URL_TSE
from src.eleitorado import ELEITORADO_BRONZE, URL_ELEITORADO

HDFS_BRONZE_TSE = "/datalake/bronze/tse"
HDFS_BRONZE_ELEITORADO = "/datalake/bronze/tse_eleitorado"
HDFS_BRONZE_IBGE = "/datalake/bronze/ibge"
IBGE_BRONZE = BRONZE / "ibge"
COLUNAS_VOLUME = ["fonte", "ano", "arquivos", "linhas", "bytes"]


@dataclass(frozen=True)
class ItemIngestao:
    """Um arquivo local mapeado para o seu caminho de destino no HDFS."""

    origem: Path
    destino_hdfs: str
    arquivo_origem: str


def planejar_ingestao(
    pasta_local: Path,
    ano: int,
    destino_base: str = HDFS_BRONZE_TSE,
) -> list[ItemIngestao]:
    """Mapeia os CSVs de um ano para /datalake/bronze/<fonte>/ano=AAAA/<mesmo nome>."""
    pasta = Path(pasta_local)
    base = destino_base.rstrip("/")
    csvs = sorted(p for p in pasta.glob("*.csv") if p.is_file())
    return [
        ItemIngestao(
            origem=csv_path,
            destino_hdfs=f"{base}/ano={ano}/{csv_path.name}",
            arquivo_origem=csv_path.name,
        )
        for csv_path in csvs
    ]


def planejar_ingestao_ibge(
    pasta_local: Path,
    destino_base: str = HDFS_BRONZE_IBGE,
) -> list[ItemIngestao]:
    """Mapeia as tabelas Parquet do IBGE para /datalake/bronze/ibge/<nome>.parquet."""
    pasta = Path(pasta_local)
    base = destino_base.rstrip("/")
    parquets = sorted(p for p in pasta.glob("*.parquet") if p.is_file())
    return [
        ItemIngestao(
            origem=pq_path,
            destino_hdfs=f"{base}/{pq_path.name}",
            arquivo_origem=pq_path.name,
        )
        for pq_path in parquets
    ]


def gerar_manifesto(
    itens: list[ItemIngestao],
    url: str,
    data_ingestao: str | None = None,
) -> list[dict]:
    """Monta o manifesto de um ano com arquivo_origem, url, data_ingestao, bytes e linhas."""
    ts = data_ingestao or datetime.now(timezone.utc).isoformat(timespec="seconds")
    registros = []
    for item in itens:
        n_linhas, _ = _contar(item.origem)
        registros.append(
            {
                "arquivo_origem": item.arquivo_origem,
                "url": url,
                "data_ingestao": ts,
                "bytes": item.origem.stat().st_size,
                "linhas": n_linhas,
            }
        )
    return registros


def montar_volume_bronze(registros: list[dict]) -> pd.DataFrame:
    """Consolida contagens por fonte/ano e acrescenta totais (TSE bruto e geral)."""
    df = pd.DataFrame(registros, columns=COLUNAS_VOLUME)
    totais = []
    tse = df[df["fonte"].isin(["tse_comparecimento", "tse_eleitorado"])]
    if len(tse):
        totais.append(
            {
                "fonte": "total_tse",
                "ano": "todos",
                "arquivos": int(tse["arquivos"].sum()),
                "linhas": int(tse["linhas"].sum()),
                "bytes": int(tse["bytes"].sum()),
            }
        )
    if len(df):
        totais.append(
            {
                "fonte": "total_geral",
                "ano": "todos",
                "arquivos": int(df["arquivos"].sum()),
                "linhas": int(df["linhas"].sum()),
                "bytes": int(df["bytes"].sum()),
            }
        )
    if totais:
        df = pd.concat([df, pd.DataFrame(totais, columns=COLUNAS_VOLUME)], ignore_index=True)
    return df


def _hdfs(*args: str) -> None:
    """Executa um comando `hdfs` via subprocess e falha com detalhe se der erro."""
    subprocess.run(["hdfs", *args], check=True)


def ingerir_fonte(
    anos: list[int],
    pasta_base: Path,
    destino_base: str,
    url_template: str,
    fonte: str,
) -> list[dict]:
    """Ingere CSVs por ano no HDFS (idempotente: substitui a pasta do ano) com manifesto.

    Mantém os CSVs locais intactos após o upload (usados em benchmarks posteriores).
    """
    base = destino_base.rstrip("/")
    resumo = []
    for ano in anos:
        pasta_local = Path(pasta_base) / str(ano)
        itens = planejar_ingestao(pasta_local, ano, destino_base=base)
        if not itens:
            raise FileNotFoundError(f"Nenhum CSV encontrado em {pasta_local}")
        pasta_hdfs = f"{base}/ano={ano}"
        manifesto = gerar_manifesto(itens, url=url_template.format(ano=ano))

        _hdfs("dfs", "-rm", "-r", "-f", pasta_hdfs)
        _hdfs("dfs", "-mkdir", "-p", pasta_hdfs)

        with tempfile.TemporaryDirectory() as tmpdir:
            caminho_manifesto = Path(tmpdir) / "_manifesto.json"
            caminho_manifesto.write_text(
                json.dumps(manifesto, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            origens = [str(item.origem) for item in itens] + [str(caminho_manifesto)]
            _hdfs("dfs", "-put", "-f", *origens, f"{pasta_hdfs}/")

        total_linhas = sum(r["linhas"] for r in manifesto)
        total_bytes = sum(r["bytes"] for r in manifesto)
        print(
            f"[HDFS] {fonte} {ano}: {len(itens)} arquivos, "
            f"{total_linhas:,} linhas, {total_bytes / 1024**2:.1f} MB -> {pasta_hdfs}",
            flush=True,
        )
        resumo.append(
            {
                "fonte": fonte,
                "ano": str(ano),
                "arquivos": len(itens),
                "linhas": total_linhas,
                "bytes": total_bytes,
            }
        )
    return resumo


def ingerir_ibge(
    pasta_local: Path = IBGE_BRONZE,
    destino_base: str = HDFS_BRONZE_IBGE,
) -> dict:
    """Ingere as tabelas Parquet do IBGE no HDFS (idempotente)."""
    base = destino_base.rstrip("/")
    itens = planejar_ingestao_ibge(pasta_local, destino_base=base)
    if not itens:
        raise FileNotFoundError(f"Nenhum Parquet encontrado em {pasta_local}")

    _hdfs("dfs", "-rm", "-r", "-f", base)
    _hdfs("dfs", "-mkdir", "-p", base)
    _hdfs("dfs", "-put", "-f", *[str(i.origem) for i in itens], f"{base}/")

    total_linhas = sum(pq.read_metadata(i.origem).num_rows for i in itens)
    total_bytes = sum(i.origem.stat().st_size for i in itens)
    print(
        f"[HDFS] ibge: {len(itens)} arquivos, "
        f"{total_linhas:,} linhas, {total_bytes / 1024**2:.2f} MB -> {base}",
        flush=True,
    )
    return {
        "fonte": "ibge",
        "ano": "2012-2024",
        "arquivos": len(itens),
        "linhas": total_linhas,
        "bytes": total_bytes,
    }


def ingerir(
    anos: list[int] = ANOS,
    anos_eleitorado: list[int] | None = None,
    incluir_ibge: bool = True,
    salvar_relatorio: bool = True,
) -> pd.DataFrame:
    """Ingere TSE (comparecimento + opcionalmente eleitorado) e IBGE na Bronze do HDFS."""
    registros = ingerir_fonte(
        anos=anos,
        pasta_base=TSE_BRONZE,
        destino_base=HDFS_BRONZE_TSE,
        url_template=URL_TSE,
        fonte="tse_comparecimento",
    )
    if anos_eleitorado:
        registros.extend(
            ingerir_fonte(
                anos=anos_eleitorado,
                pasta_base=ELEITORADO_BRONZE,
                destino_base=HDFS_BRONZE_ELEITORADO,
                url_template=URL_ELEITORADO,
                fonte="tse_eleitorado",
            )
        )
    if incluir_ibge:
        registros.append(ingerir_ibge())

    df = montar_volume_bronze(registros)
    if salvar_relatorio:
        REPORTS.mkdir(parents=True, exist_ok=True)
        df.to_csv(REPORTS / "volume_bronze.csv", index=False)
    return df


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Ingestão da camada Bronze no HDFS")
    p.add_argument("--anos", nargs="+", type=int, default=ANOS)
    p.add_argument(
        "--anos-eleitorado",
        nargs="*",
        type=int,
        default=[],
        help="anos da fonte complementar perfil_eleitorado (plano B)",
    )
    p.add_argument(
        "--sem-ibge",
        action="store_true",
        help="não ingere as tabelas do IBGE",
    )
    args = p.parse_args(argv)
    df = ingerir(
        anos=args.anos,
        anos_eleitorado=args.anos_eleitorado,
        incluir_ibge=not args.sem_ibge,
        salvar_relatorio=True,
    )
    print("\nResumo da Bronze:")
    print(df.to_string(index=False))


if __name__ == "__main__":
    main()

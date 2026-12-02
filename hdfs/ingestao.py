"""Ingestão da camada Bronze no HDFS com manifesto por ano e relatório de volume."""
import argparse
import json
import subprocess
import sys
import tempfile
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

if __package__ in (None, ""):  # execução direta: python /repo/hdfs/ingestao.py
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.coleta import _contar
from src.config import ANOS, BRONZE, REPORTS, TSE_BRONZE, URL_TSE
from src.eleitorado import ANOS_ELEITORADO_PADRAO, ELEITORADO_BRONZE, URL_ELEITORADO

HDFS_BRONZE = "/datalake/bronze"
HDFS_BRONZE_TSE = f"{HDFS_BRONZE}/tse"
HDFS_BRONZE_ELEITORADO = f"{HDFS_BRONZE}/tse_eleitorado"
HDFS_BRONZE_IBGE = f"{HDFS_BRONZE}/ibge"
IBGE_BRONZE = BRONZE / "ibge"
URL_IBGE = "https://apisidra.ibge.gov.br"
MINIMO_LINHAS_BRONZE = 50_000_000
COLUNAS_VOLUME = ["fonte", "ano", "arquivos", "linhas", "bytes"]
_ORDEM_FONTES = {"tse_comparecimento": 0, "tse_eleitorado": 1, "ibge": 2}
_MAPA_PASTA_FONTE = {
    "tse": "tse_comparecimento",
    "tse_eleitorado": "tse_eleitorado",
    "ibge": "ibge",
}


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


def gerar_manifesto_ibge(
    itens: list[ItemIngestao],
    url: str = URL_IBGE,
    data_ingestao: str | None = None,
) -> list[dict]:
    """Monta o manifesto das tabelas Parquet do IBGE com os mesmos cinco campos."""
    ts = data_ingestao or datetime.now(timezone.utc).isoformat(timespec="seconds")
    return [
        {
            "arquivo_origem": item.arquivo_origem,
            "url": url,
            "data_ingestao": ts,
            "bytes": item.origem.stat().st_size,
            "linhas": pq.read_metadata(item.origem).num_rows,
        }
        for item in itens
    ]


def fonte_e_ano_do_caminho(caminho_hdfs: str) -> tuple[str, str]:
    """Infere (fonte, ano) a partir do caminho de um _manifesto.json no HDFS."""
    partes = [p for p in caminho_hdfs.strip().split("/") if p]
    if "bronze" in partes:
        apos = partes[partes.index("bronze") + 1 :]
    else:
        apos = partes[-3:]
    pasta_fonte = apos[0]
    fonte = _MAPA_PASTA_FONTE.get(pasta_fonte, pasta_fonte)
    for parte in apos[1:]:
        if parte.startswith("ano="):
            return fonte, parte.split("=", 1)[1]
    return fonte, "2012-2024" if fonte == "ibge" else "todos"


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


def volume_bronze_dos_manifestos(manifestos: list[dict]) -> pd.DataFrame:
    """Gera o relatório completo de volume a partir da lista de manifestos da Bronze."""
    por_chave: dict[tuple[str, str], dict] = {}
    for manifesto in manifestos:
        fonte = str(manifesto["fonte"])
        ano = str(manifesto["ano"])
        arquivos = manifesto["arquivos"]
        por_chave[(fonte, ano)] = {
            "fonte": fonte,
            "ano": ano,
            "arquivos": len(arquivos),
            "linhas": sum(int(a["linhas"]) for a in arquivos),
            "bytes": sum(int(a["bytes"]) for a in arquivos),
        }
    chaves_ordenadas = sorted(
        por_chave,
        key=lambda k: (_ORDEM_FONTES.get(k[0], 99), k[0], k[1]),
    )
    return montar_volume_bronze([por_chave[k] for k in chaves_ordenadas])


def decidir_anos_eleitorado(
    total_comparecimento: int,
    anos_eleitorado_existentes: Iterable[int] = (),
    anos_explicitos: list[int] | None = None,
    minimo: int = MINIMO_LINHAS_BRONZE,
    padrao: list[int] = ANOS_ELEITORADO_PADRAO,
) -> list[int]:
    """Decide quais anos do plano B ingerir (automático abaixo de 50M, com override explícito)."""
    if anos_explicitos is not None:
        return list(anos_explicitos)
    if total_comparecimento < minimo and not list(anos_eleitorado_existentes):
        return list(padrao)
    return []


def _hdfs(*args: str) -> None:
    """Executa um comando `hdfs` via subprocess e falha com detalhe se der erro."""
    subprocess.run(["hdfs", *args], check=True)


def _hdfs_saida(*args: str) -> str:
    """Executa um comando `hdfs` e devolve a saída padrão (texto)."""
    proc = subprocess.run(["hdfs", *args], check=True, capture_output=True, text=True)
    return proc.stdout


def ler_manifestos_hdfs(
    bronze_hdfs: str = HDFS_BRONZE,
    pasta_ibge_local: Path = IBGE_BRONZE,
) -> list[dict]:
    """Lê todos os _manifesto.json presentes na Bronze do HDFS (mais IBGE)."""
    base = bronze_hdfs.rstrip("/")
    caminhos = [
        linha.strip()
        for linha in _hdfs_saida("dfs", "-find", base, "-name", "_manifesto.json").splitlines()
        if linha.strip()
    ]
    manifestos: list[dict] = []
    for caminho in sorted(caminhos):
        fonte, ano = fonte_e_ano_do_caminho(caminho)
        arquivos = json.loads(_hdfs_saida("dfs", "-cat", caminho))
        manifestos.append({"fonte": fonte, "ano": ano, "arquivos": arquivos})

    # Compatibilidade quando /datalake/bronze/ibge/*.parquet foi ingerido sem _manifesto.json
    if not any(m["fonte"] == "ibge" for m in manifestos):
        pasta_ibge_hdfs = f"{base}/ibge"
        proc = subprocess.run(
            ["hdfs", "dfs", "-ls", pasta_ibge_hdfs],
            capture_output=True,
            text=True,
        )
        if proc.returncode == 0:
            nomes_hdfs = {
                Path(linha.split()[-1]).name
                for linha in proc.stdout.splitlines()
                if ".parquet" in linha
            }
            itens_ibge = [
                i for i in planejar_ingestao_ibge(pasta_ibge_local, destino_base=pasta_ibge_hdfs)
                if i.arquivo_origem in nomes_hdfs
            ]
            if itens_ibge:
                manifestos.append(
                    {
                        "fonte": "ibge",
                        "ano": "2012-2024",
                        "arquivos": gerar_manifesto_ibge(itens_ibge),
                    }
                )
    return manifestos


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
    """Ingere as tabelas Parquet do IBGE no HDFS (idempotente) com manifesto."""
    base = destino_base.rstrip("/")
    itens = planejar_ingestao_ibge(pasta_local, destino_base=base)
    if not itens:
        raise FileNotFoundError(f"Nenhum Parquet encontrado em {pasta_local}")
    manifesto = gerar_manifesto_ibge(itens)

    _hdfs("dfs", "-rm", "-r", "-f", base)
    _hdfs("dfs", "-mkdir", "-p", base)
    with tempfile.TemporaryDirectory() as tmpdir:
        caminho_manifesto = Path(tmpdir) / "_manifesto.json"
        caminho_manifesto.write_text(
            json.dumps(manifesto, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        origens = [str(i.origem) for i in itens] + [str(caminho_manifesto)]
        _hdfs("dfs", "-put", "-f", *origens, f"{base}/")

    total_linhas = sum(r["linhas"] for r in manifesto)
    total_bytes = sum(r["bytes"] for r in manifesto)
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


def atualizar_volume_bronze(salvar_relatorio: bool = True) -> pd.DataFrame:
    """Reconstrói reports/volume_bronze.csv a partir de todos os manifestos no HDFS."""
    df = volume_bronze_dos_manifestos(ler_manifestos_hdfs())
    if salvar_relatorio:
        REPORTS.mkdir(parents=True, exist_ok=True)
        df.to_csv(REPORTS / "volume_bronze.csv", index=False)
    return df


def ingerir(
    anos: list[int] | None = None,
    anos_eleitorado: list[int] | None = None,
    incluir_ibge: bool = True,
    salvar_relatorio: bool = True,
) -> pd.DataFrame:
    """Ingere TSE (comparecimento + plano B automático) e IBGE e consolida a Bronze completa."""
    anos_comp = list(ANOS) if anos is None else list(anos)
    if anos_comp:
        ingerir_fonte(
            anos=anos_comp,
            pasta_base=TSE_BRONZE,
            destino_base=HDFS_BRONZE_TSE,
            url_template=URL_TSE,
            fonte="tse_comparecimento",
        )
    if incluir_ibge:
        ingerir_ibge()

    manifestos = ler_manifestos_hdfs()
    total_comp = sum(
        int(arq["linhas"])
        for m in manifestos
        if m["fonte"] == "tse_comparecimento"
        for arq in m["arquivos"]
    )
    eleitorado_existentes = [
        int(m["ano"])
        for m in manifestos
        if m["fonte"] == "tse_eleitorado" and str(m["ano"]).isdigit()
    ]
    anos_el = decidir_anos_eleitorado(
        total_comparecimento=total_comp,
        anos_eleitorado_existentes=eleitorado_existentes,
        anos_explicitos=anos_eleitorado,
    )
    if anos_el:
        ingerir_fonte(
            anos=anos_el,
            pasta_base=ELEITORADO_BRONZE,
            destino_base=HDFS_BRONZE_ELEITORADO,
            url_template=URL_ELEITORADO,
            fonte="tse_eleitorado",
        )
        manifestos = ler_manifestos_hdfs()

    df = volume_bronze_dos_manifestos(manifestos)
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
        default=None,
        help="sobrescreve os anos do plano B (se omitido, aciona automaticamente abaixo de 50M)",
    )
    p.add_argument(
        "--sem-ibge",
        action="store_true",
        help="não ingere as tabelas do IBGE",
    )
    p.add_argument(
        "--apenas-relatorio",
        action="store_true",
        help="regera reports/volume_bronze.csv a partir dos manifestos no HDFS sem reenviar dados",
    )
    args = p.parse_args(argv)
    if args.apenas_relatorio:
        df = atualizar_volume_bronze(salvar_relatorio=True)
    else:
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

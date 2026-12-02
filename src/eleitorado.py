"""Coleta e leitura mínima da fonte complementar perfil_eleitorado (TSE, plano B)."""
import argparse
import sys
import zipfile
from pathlib import Path

import pandas as pd

if __package__ in (None, ""):  # execução direta: python src/eleitorado.py
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.coleta import CHUNK, MARCADOR_DERIVADOS, _contar, baixar
from src.config import BRONZE, ENCODING, SEP

URL_ELEITORADO = (
    "https://cdn.tse.jus.br/estatistica/sead/odsele/"
    "perfil_eleitorado/perfil_eleitorado_{ano}.zip"
)
ELEITORADO_BRONZE = BRONZE / "tse_eleitorado"
ANOS_ELEITORADO_PADRAO: list[int] = [2024]


def ler_eleitorado(caminho: Path) -> pd.DataFrame:
    """Lê um CSV do perfil_eleitorado com separador e codificação do TSE."""
    df = pd.read_csv(caminho, sep=SEP, encoding=ENCODING, dtype=str)
    if "QT_ELEITORES" in df.columns:
        df["QT_ELEITORES"] = pd.to_numeric(df["QT_ELEITORES"], errors="coerce").astype("Int64")
    return df


def contar_linhas(caminho: Path) -> int:
    """Conta as linhas de dados de um CSV (exclui o cabeçalho) em streaming."""
    linhas, _ = _contar(Path(caminho))
    return linhas


def baixar_eleitorado(ano: int, pasta_base: Path = ELEITORADO_BRONZE) -> Path:
    """Baixa perfil_eleitorado_<ano>.zip reutilizando o helper com retry da coleta."""
    url = URL_ELEITORADO.format(ano=ano)
    destino = Path(pasta_base) / f"perfil_eleitorado_{ano}.zip"
    return baixar(url, destino)


def _indice_coluna_uf(cabecalho: bytes) -> int:
    colunas = [
        c.strip().strip('"').upper()
        for c in cabecalho.decode(ENCODING).rstrip("\r\n").split(SEP)
    ]
    return colunas.index("SG_UF")


def _derivar_ufs_ausentes(
    zf: zipfile.ZipFile,
    nome_brasil: str,
    pasta: Path,
    ufs_existentes: set[str],
) -> None:
    """Deriva do *BRASIL* as UFs sem arquivo próprio, localizando SG_UF pelo cabeçalho."""
    abertos: dict[str, object] = {}
    cabecalho = b""
    idx_uf = -1
    try:
        with zf.open(nome_brasil) as src:
            for n, linha in enumerate(src):
                if n == 0:
                    cabecalho = linha
                    idx_uf = _indice_coluna_uf(cabecalho)
                    continue
                campos = linha.split(SEP.encode(ENCODING), idx_uf + 1)
                if len(campos) <= idx_uf:
                    continue
                uf = campos[idx_uf].strip().strip(b'"').decode(ENCODING)
                if uf in ufs_existentes:
                    continue
                if uf not in abertos:
                    alvo = pasta / Path(nome_brasil).name.replace("BRASIL", uf)
                    abertos[uf] = open(alvo, "wb")
                    abertos[uf].write(cabecalho)
                abertos[uf].write(linha)
    finally:
        for f in abertos.values():
            f.close()


def extrair_eleitorado(zip_path: Path, pasta: Path) -> list[Path]:
    """Extrai os CSVs por UF sem duplicar o consolidado *BRASIL*."""
    pasta = Path(pasta)
    pasta.mkdir(parents=True, exist_ok=True)
    saida: list[Path] = []
    brasil = None
    with zipfile.ZipFile(zip_path) as z:
        for nome in z.namelist():
            base = Path(nome).name
            if not base.lower().endswith(".csv"):
                continue
            if "BRASIL" in base.upper():
                brasil = nome
                continue
            alvo = pasta / base
            if not alvo.exists() or alvo.stat().st_size != z.getinfo(nome).file_size:
                with z.open(nome) as src, open(alvo, "wb") as dst:
                    while bloco := src.read(CHUNK):
                        dst.write(bloco)
            saida.append(alvo)
        marcador = pasta / MARCADOR_DERIVADOS
        if brasil is not None:
            ufs = {Path(a).stem.split("_")[-1] for a in saida}
            if not marcador.exists():
                _derivar_ufs_ausentes(z, brasil, pasta, ufs)
                marcador.write_text("ok", encoding="utf-8")
            saida += [c for c in pasta.glob("*.csv") if c not in saida]
    return sorted(saida)


def coletar_eleitorado(ano: int, pasta_base: Path = ELEITORADO_BRONZE) -> list[Path]:
    """Baixa e extrai os CSVs por UF de perfil_eleitorado para o ano informado."""
    pasta_base = Path(pasta_base)
    zip_path = baixar_eleitorado(ano, pasta_base=pasta_base)
    return extrair_eleitorado(zip_path, pasta_base / str(ano))


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Coleta TSE: perfil do eleitorado (plano B)")
    p.add_argument("--anos", nargs="+", type=int, default=ANOS_ELEITORADO_PADRAO)
    args = p.parse_args(argv)
    for ano in args.anos:
        csvs = coletar_eleitorado(ano)
        total = sum(contar_linhas(c) for c in csvs)
        print(f"perfil_eleitorado {ano}: {len(csvs)} CSVs, {total:,} linhas")


if __name__ == "__main__":
    main()

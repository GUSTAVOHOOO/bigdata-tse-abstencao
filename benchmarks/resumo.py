"""Resume `benchmarks/resultados.csv`: por configuração, as quentes (n, mediana, desvio), a fria e as falhas.

Uso: .venv/Scripts/python.exe -m benchmarks.resumo [--exp E1] [--md saida.md]
A mediana e o desvio-padrão (amostral) usam só as execuções quentes com tempo numérico.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

CHAVES = ["experimento", "tecnologia", "formato", "fracao_dados", "executores", "consulta"]


def ler(caminho: Path = Path("benchmarks/resultados.csv")) -> pd.DataFrame:
    df = pd.read_csv(caminho, dtype=str, keep_default_na=False)
    df["tempo_num"] = pd.to_numeric(df["tempo_s"], errors="coerce")
    df["fria_b"] = df["fria"].str.lower() == "true"
    for c in ("shuffle_mb", "n_tarefas", "memoria_mb", "latencia_rede_ms", "tempo_servidor_ms", "tamanho_mb"):
        df[c + "_num"] = pd.to_numeric(df[c], errors="coerce")
    return df


def resumir(df: pd.DataFrame) -> pd.DataFrame:
    linhas = []
    for chave, g in df.groupby(CHAVES, sort=False, dropna=False):
        quentes = g[~g["fria_b"]]
        ok = quentes["tempo_num"].dropna()
        fria = g[g["fria_b"]]
        falhas = g[g["tempo_num"].isna()]["tempo_s"].value_counts().to_dict()
        linhas.append({
            **dict(zip(CHAVES, chave)),
            "quentes_ok": len(ok),
            "quentes_total": len(quentes),
            "fria": "sim" if len(fria) else "não",
            "fria_s": fria["tempo_num"].iloc[0] if len(fria) and pd.notna(fria["tempo_num"].iloc[0]) else None,
            "mediana_s": ok.median() if len(ok) else None,
            "desvio_s": ok.std() if len(ok) > 1 else None,
            "memoria_mb_med": quentes["memoria_mb_num"].median(),
            "shuffle_mb_med": quentes["shuffle_mb_num"].median(),
            "n_tarefas_med": quentes["n_tarefas_num"].median(),
            "falhas": ", ".join(f"{k}×{v}" for k, v in falhas.items()),
        })
    return pd.DataFrame(linhas)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--exp")
    p.add_argument("--csv", default="benchmarks/resultados.csv")
    p.add_argument("--md")
    args = p.parse_args()
    df = ler(Path(args.csv))
    if args.exp:
        df = df[df["experimento"] == args.exp]
    r = resumir(df)
    pd.set_option("display.width", 250, "display.max_columns", 30, "display.max_rows", 500)
    texto = r.round(3).to_string(index=False)
    print(texto)
    if args.md:
        Path(args.md).write_text(r.round(3).to_markdown(index=False) if hasattr(r, "to_markdown") else texto, encoding="utf-8")


if __name__ == "__main__":
    main()

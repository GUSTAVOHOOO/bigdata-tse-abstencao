"""Registro das execuções em `benchmarks/resultados.csv` (uma linha por execução, colunas fixas).

Os experimentos rodam no host (pandas, DuckDB, Supabase, Mongo) e no contêiner (Spark). Os dois
acrescentam ao mesmo arquivo, nunca ao mesmo tempo.
"""
from __future__ import annotations

import csv
import os
import platform
from datetime import datetime
from pathlib import Path

CAMINHO_PADRAO = Path("benchmarks/resultados.csv")

COLUNAS: list[str] = [
    "experimento", "tecnologia", "formato", "fracao_dados", "executores", "repeticao", "tempo_s",
    "consulta", "memoria_mb", "cpu_pct", "shuffle_mb", "n_tarefas", "linhas_resultado",
    "latencia_rede_ms", "tempo_servidor_ms", "tamanho_mb", "fria", "observacao", "inicio_iso", "hardware",
]
OBRIGATORIAS = ("experimento", "tecnologia", "repeticao", "tempo_s", "hardware")
FALHAS = ("falha_memoria", "falha_timeout", "falha_cota")


def agora_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def registrar(linha: dict, caminho: Path = CAMINHO_PADRAO) -> None:
    """Acrescenta `linha` ao CSV. Recusa coluna desconhecida e campo obrigatório ausente.

    Colunas não informadas ficam vazias; `inicio_iso` recebe o horário atual quando falta. Se o arquivo
    já existe, o cabeçalho precisa ser o esperado (senão as linhas ficariam desalinhadas).
    """
    desconhecidas = sorted(set(linha) - set(COLUNAS))
    if desconhecidas:
        raise ValueError(f"colunas desconhecidas: {desconhecidas}; válidas: {COLUNAS}")
    faltam = [c for c in OBRIGATORIAS if linha.get(c) in (None, "")]
    if faltam:
        raise ValueError(f"campos obrigatórios ausentes: {faltam}")

    caminho = Path(caminho)
    novo = not caminho.exists() or caminho.stat().st_size == 0
    if not novo:
        with caminho.open(encoding="utf-8", newline="") as f:
            cabecalho = next(csv.reader(f), [])
        if cabecalho != COLUNAS:
            raise ValueError(f"cabeçalho de {caminho} difere do esperado: {cabecalho}")
    else:
        caminho.parent.mkdir(parents=True, exist_ok=True)

    completa = {c: linha.get(c, "") for c in COLUNAS}
    if completa["inicio_iso"] in ("", None):
        completa["inicio_iso"] = agora_iso()
    for c, v in completa.items():
        if v is None:
            completa[c] = ""
        elif isinstance(v, bool):
            completa[c] = str(v)
        elif isinstance(v, float):
            completa[c] = f"{v:.6g}" if c != "tempo_s" else f"{v:.4f}"
    with caminho.open("a", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUNAS, lineterminator="\n")
        if novo:
            w.writeheader()
        w.writerow(completa)


def _modelo_cpu() -> str:
    if platform.system() == "Windows":
        try:
            import winreg

            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r"HARDWARE\DESCRIPTION\System\CentralProcessor\0") as k:
                return winreg.QueryValueEx(k, "ProcessorNameString")[0].strip()
        except OSError:
            pass
    try:
        with open("/proc/cpuinfo", encoding="utf-8") as f:
            for linha in f:
                if linha.lower().startswith("model name"):
                    return linha.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "CPU desconhecida"


def hardware(extra: str = "") -> str:
    """Descrição do ambiente da execução: CPU, núcleos lógicos, RAM e sistema (mais `extra`, ex.: o Spark)."""
    import psutil

    ram = psutil.virtual_memory().total / 2**30
    no_conteiner = os.path.exists("/.dockerenv")
    sistema = f"{platform.system()} {platform.release()}"
    if platform.system() == "Windows" and int(platform.version().split(".")[-1] or 0) >= 22000:
        sistema = "Windows 11"  # platform.release() ainda diz "10" no Windows 11
    if no_conteiner:
        sistema = "contêiner Docker (VM WSL2 de 6 vCPU e 10 GB, host Windows 11)"
    partes = [_modelo_cpu(), f"{os.cpu_count()} núcleos lógicos", f"{ram:.1f} GB de RAM", sistema]
    if extra:
        partes.append(extra)
    return "; ".join(partes)

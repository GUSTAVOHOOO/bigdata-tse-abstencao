"""Medição de uma execução: tempo, memória máxima e CPU, com limite de tempo e de memória.

`medir(fn)` roda `fn` num subprocesso (pandas, DuckDB, clientes dos bancos) e acompanha a árvore de
processos com psutil. Estourar o tempo ou a memória não é erro: vira o rótulo `falha_timeout` ou
`falha_memoria`, que o protocolo do projeto manda registrar como resultado. Com `isolado=False`, a
`fn` roda numa thread do processo atual, para o Spark reaproveitar a SparkSession entre as repetições
(a árvore medida é a do driver: Python + JVM do driver).
"""
from __future__ import annotations

import multiprocessing as mp
import os
import threading
import time
from dataclasses import dataclass
from typing import Callable

import psutil

FALHA_TIMEOUT = "falha_timeout"
FALHA_MEMORIA = "falha_memoria"
FALHA_COTA = "falha_cota"
INTERVALO_S = 0.2
ESPERA_CANCELAMENTO_S = 120


class FalhaCota(Exception):
    """A função medida bateu na cota de armazenamento do serviço (vira o rótulo `falha_cota`)."""


@dataclass
class Medicao:
    tempo_s: float | str
    memoria_mb: float | None = None
    cpu_pct: float | None = None
    linhas: int | None = None
    detalhe: str = ""

    @property
    def falhou(self) -> bool:
        return isinstance(self.tempo_s, str)


class _Amostrador:
    """Soma RSS e tempo de CPU da árvore de processos de `pid` (pico de RSS; CPU em segundos de processador)."""

    def __init__(self, pid: int) -> None:
        self.pid = pid
        self.pico_rss = 0
        self._cpu: dict[int, float] = {}
        self._base: dict[int, float] | None = None

    def _arvore(self) -> list[psutil.Process]:
        try:
            raiz = psutil.Process(self.pid)
            return [raiz, *raiz.children(recursive=True)]
        except psutil.NoSuchProcess:
            return []

    def amostrar(self) -> int:
        rss = 0
        for p in self._arvore():
            try:
                rss += p.memory_info().rss
                t = p.cpu_times()
                self._cpu[p.pid] = t.user + t.system
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        if self._base is None:
            self._base = dict(self._cpu)
        self.pico_rss = max(self.pico_rss, rss)
        return rss

    def cpu_segundos(self) -> float:
        base = self._base or {}
        return sum(max(v - base.get(pid, 0.0), 0.0) for pid, v in self._cpu.items())

    def matar(self) -> None:
        for p in reversed(self._arvore()):
            try:
                p.kill()
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass


def _filho(fn: Callable[[], int | None], envio) -> None:
    inicio = time.perf_counter()
    try:
        linhas = fn()
        envio.send(("ok", time.perf_counter() - inicio, linhas))
    except MemoryError:
        envio.send(("memoria", time.perf_counter() - inicio, None))
    except FalhaCota as e:
        envio.send(("cota", time.perf_counter() - inicio, str(e)))
    except BaseException as e:  # noqa: BLE001 - o pai decide o que fazer com o erro
        envio.send(("erro", time.perf_counter() - inicio, f"{type(e).__name__}: {e}"))


def _medicao_final(tempo, amostrador: _Amostrador, inicio_parede: float, linhas=None, detalhe="") -> Medicao:
    parede = max(time.perf_counter() - inicio_parede, 1e-9)
    cpu = 100.0 * amostrador.cpu_segundos() / parede
    return Medicao(tempo, round(amostrador.pico_rss / 2**20, 1), round(cpu, 1), linhas, detalhe)


def medir(
    fn: Callable[[], int | None],
    timeout_s: int = 1800,
    *,
    isolado: bool = True,
    limite_mem_mb: float | None = None,
    cancelar: Callable[[], None] | None = None,
) -> Medicao:
    """Executa `fn()` e devolve a `Medicao`. `fn` devolve o número de linhas do resultado (ou None).

    `limite_mem_mb` mata a execução quando o RSS da árvore passa do valor (`falha_memoria`); sem ele,
    só um `MemoryError` da própria `fn` conta. `cancelar` é chamado no estouro de tempo ou de memória
    quando `isolado=False` (por exemplo `spark.sparkContext.cancelAllJobs`). Exceções da `fn` são
    relançadas como `RuntimeError`: um erro de programação não é resultado de benchmark.
    """
    return _medir_isolado(fn, timeout_s, limite_mem_mb) if isolado else _medir_na_thread(fn, timeout_s, limite_mem_mb, cancelar)


# Códigos de saída que indicam falta de memória: SIGKILL do OOM killer no Linux (-9 no multiprocessing, 137 no shell) e,
# no Windows, STATUS_NO_MEMORY (0xC0000017) e STATUS_COMMITMENT_LIMIT (0xC000012D).
CODIGOS_OOM = {-9, 137, 0xC0000017, 0xC000012D}


def morte_por_memoria(exitcode: int | None, pico_rss_mb: float, limite_mem_mb: float | None) -> bool:
    """Um filho que morreu sem avisar só conta como `falha_memoria` se o código de saída for o de falta de
    memória ou se o RSS medido já estava a 90% do teto configurado."""
    if exitcode is not None and (exitcode in CODIGOS_OOM or (exitcode & 0xFFFFFFFF) in CODIGOS_OOM):
        return True
    return limite_mem_mb is not None and pico_rss_mb >= 0.9 * limite_mem_mb


def _medir_isolado(fn, timeout_s: int, limite_mem_mb: float | None) -> Medicao:
    ctx = mp.get_context("spawn")
    recebe, envio = ctx.Pipe(duplex=False)
    proc = ctx.Process(target=_filho, args=(fn, envio), daemon=True)
    inicio = time.perf_counter()
    proc.start()
    envio.close()
    am = _Amostrador(proc.pid)
    rotulo = None
    while proc.is_alive():
        rss = am.amostrar()
        if time.perf_counter() - inicio > timeout_s:
            rotulo = FALHA_TIMEOUT
        elif limite_mem_mb is not None and rss / 2**20 > limite_mem_mb:
            rotulo = FALHA_MEMORIA
        if rotulo:
            am.matar()
            break
        time.sleep(INTERVALO_S)
    proc.join(10)
    am.amostrar()
    try:
        mensagem = recebe.recv() if recebe.poll() else None
    except (BrokenPipeError, EOFError, OSError):  # o filho foi morto antes de responder
        mensagem = None
    recebe.close()
    if rotulo:
        return _medicao_final(rotulo, am, inicio)
    if mensagem is None:  # o processo morreu sem avisar
        if morte_por_memoria(proc.exitcode, am.pico_rss / 2**20, limite_mem_mb):
            return _medicao_final(FALHA_MEMORIA, am, inicio, detalhe=f"processo encerrado sem resposta, compatível com falta de memória (código {proc.exitcode})")
        raise RuntimeError(
            f"o processo medido morreu sem resposta (código {proc.exitcode}, pico de RSS {am.pico_rss / 2**20:.0f} MB) "
            "e nada indica falta de memória: isso é um erro, não um resultado de benchmark"
        )
    estado, tempo, extra = mensagem
    if estado == "ok":
        return _medicao_final(tempo, am, inicio, linhas=extra)
    if estado == "memoria":
        return _medicao_final(FALHA_MEMORIA, am, inicio, detalhe="MemoryError")
    if estado == "cota":
        return _medicao_final(FALHA_COTA, am, inicio, detalhe=extra)
    raise RuntimeError(f"a função medida falhou: {extra}")


def _medir_na_thread(fn, timeout_s: int, limite_mem_mb: float | None, cancelar) -> Medicao:
    saida: dict = {}

    def alvo() -> None:
        t0 = time.perf_counter()
        try:
            saida["linhas"] = fn()
            saida["tempo"] = time.perf_counter() - t0  # medido na própria thread, sem a granularidade do laço do pai
        except MemoryError:
            saida["memoria"] = True
        except FalhaCota as e:
            saida["cota"] = str(e)
        except BaseException as e:  # noqa: BLE001
            saida["erro"] = e

    am = _Amostrador(os.getpid())
    am.amostrar()
    thread = threading.Thread(target=alvo, daemon=True)
    inicio = time.perf_counter()
    thread.start()
    rotulo = None
    while thread.is_alive():
        rss = am.amostrar()
        if time.perf_counter() - inicio > timeout_s:
            rotulo = FALHA_TIMEOUT
        elif limite_mem_mb is not None and rss / 2**20 > limite_mem_mb:
            rotulo = FALHA_MEMORIA
        if rotulo:
            if cancelar:
                cancelar()
            thread.join(ESPERA_CANCELAMENTO_S)
            break
        thread.join(INTERVALO_S)  # acorda assim que a thread termina
    fim = saida.get("tempo", time.perf_counter() - inicio)
    am.amostrar()
    if rotulo:
        return _medicao_final(rotulo, am, inicio)
    if saida.get("memoria"):
        return _medicao_final(FALHA_MEMORIA, am, inicio, detalhe="MemoryError")
    if "cota" in saida:
        return _medicao_final(FALHA_COTA, am, inicio, detalhe=saida["cota"])
    if "erro" in saida:
        raise RuntimeError(f"a função medida falhou: {type(saida['erro']).__name__}: {saida['erro']}") from saida["erro"]
    return _medicao_final(fim, am, inicio, linhas=saida.get("linhas"))

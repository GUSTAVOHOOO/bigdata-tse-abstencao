"""Fontes de dados do painel: o Supabase (PostgreSQL) e o MongoDB Atlas, com a mesma interface.

Cada fonte recebe o nome de uma consulta (`indicadores`, `serie`, `mapa_uf`, `perfil` ou `ranking_uf`) e os
filtros, e devolve um `Resultado` com o DataFrame, o tempo da consulta em milissegundos e o nome da fonte.
O SQL e os pipelines vêm de `app.consultas_painel`. A conexão com o Supabase usa o psycopg direto (o pacote
local `supabase/` do projeto esconde o cliente `supabase` do PyPI, então ele não é usado).

As credenciais chegam de fora (o painel lê `st.secrets`; os testes leem o `.env`) e nunca são impressas.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Protocol

import pandas as pd

from app.consultas_painel import COLUNAS, CONSULTAS, montar_pipeline, montar_sql, usa_amostra


@dataclass
class Filtros:
    """Os filtros do painel. O turno é sempre um só (os aptos se repetem entre os turnos)."""

    anos: tuple[int, int] = (2012, 2024)
    turno: int = 1
    regioes: list[str] = field(default_factory=list)
    ufs: list[str] = field(default_factory=list)
    faixas: list[str] = field(default_factory=list)  # rótulos do TSE, por exemplo "18 ANOS"


@dataclass
class Resultado:
    df: pd.DataFrame
    tempo_ms: float
    fonte: str
    amostra: bool = False  # verdadeiro quando os números vêm da amostra de 1% (são estimativas)
    consulta: str = ""


class Fonte(Protocol):
    nome: str

    def consultar(self, consulta: str, filtros: Filtros) -> Resultado: ...


def _validar(consulta: str, filtros: Filtros) -> None:
    if consulta not in CONSULTAS:
        raise ValueError(f"consulta desconhecida: {consulta!r}")
    if filtros.turno not in (1, 2):
        raise ValueError("o turno precisa ser 1 ou 2")
    if filtros.anos[0] > filtros.anos[1]:
        raise ValueError("o ano inicial não pode passar do final")


class FonteSupabase:
    """PostgreSQL do Supabase. A conexão é aberta na primeira consulta e reaberta se o servidor a fechar."""

    nome = "Supabase"

    def __init__(self, url: str):
        self.url = url
        self._conn = None

    def _conexao(self):
        import psycopg

        if self._conn is None or self._conn.closed:
            # prepare_threshold=None: o pooler do Supabase não aceita comandos preparados
            self._conn = psycopg.connect(self.url, autocommit=True, prepare_threshold=None, connect_timeout=20)
        return self._conn

    def consultar(self, consulta: str, filtros: Filtros) -> Resultado:
        import psycopg

        _validar(consulta, filtros)
        sql, params = montar_sql(consulta, filtros)
        for tentativa in (1, 2):
            try:
                t0 = time.perf_counter()
                cur = self._conexao().execute(sql, params)
                linhas = cur.fetchall()
                colunas = [c.name for c in cur.description]
                break
            except psycopg.OperationalError as erro:
                # Só a conexão derrubada (fechada ou quebrada) ou que não abriu merece nova tentativa. O tempo
                # esgotado da consulta (QueryCanceled, 60 s) e os demais erros do servidor sobem na hora.
                if isinstance(erro, psycopg.errors.QueryCanceled) or not self._conexao_perdida():
                    raise
                self.fechar()
                if tentativa == 2:
                    raise
        df = pd.DataFrame(linhas, columns=colunas)
        for c in ("taxa_abstencao", "variacao_pp"):  # numeric do Postgres chega como Decimal
            if c in df:
                df[c] = df[c].astype(float)
        ms = (time.perf_counter() - t0) * 1000
        return Resultado(df[COLUNAS[consulta]], ms, self.nome, usa_amostra(consulta, filtros), consulta)

    def _conexao_perdida(self) -> bool:
        """Verdadeiro se não há conexão aberta (nem chegou a abrir) ou se o psycopg a marcou como fechada/quebrada."""
        return self._conn is None or self._conn.closed or self._conn.broken

    def fechar(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None


class FonteMongo:
    """MongoDB Atlas. O cliente é criado na primeira consulta e reaproveitado."""

    nome = "MongoDB"

    def __init__(self, uri: str, db: str):
        self.uri = uri
        self.nome_db = db
        self._cliente = None

    @property
    def db(self):
        from pymongo import MongoClient

        if self._cliente is None:
            self._cliente = MongoClient(self.uri, serverSelectionTimeoutMS=20000)
        return self._cliente[self.nome_db]

    def consultar(self, consulta: str, filtros: Filtros) -> Resultado:
        _validar(consulta, filtros)
        colecao, pipeline = montar_pipeline(consulta, filtros)
        t0 = time.perf_counter()
        linhas = list(self.db[colecao].aggregate(pipeline, allowDiskUse=True))
        df = pd.DataFrame(linhas, columns=COLUNAS[consulta])
        ms = (time.perf_counter() - t0) * 1000
        return Resultado(df, ms, self.nome, usa_amostra(consulta, filtros), consulta)

    def fechar(self) -> None:
        if self._cliente is not None:
            self._cliente.close()
            self._cliente = None

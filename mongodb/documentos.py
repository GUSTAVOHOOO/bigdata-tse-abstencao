"""Documentos do MongoDB: a fato com as dimensões embutidas, os municípios e as agregadas.

A fato vira um documento por linha de `fato_recorte`. As dimensões não são refeitas sobre a amostra:
são as cópias exportadas pela Task 6, e o documento embute os atributos de cada uma. O IBGE fica numa
coleção própria, `municipios`, referenciada pelo `local.cod_ibge` (que é o `_id` do município).

Valores ausentes viram `None` (campo presente, valor nulo), sempre, em todas as coleções. Os números
são `int` e `float` do Python, as marcas são `bool` e a data do turno é `datetime` (data BSON).
"""
from __future__ import annotations

from typing import Iterator

import pandas as pd

# Chaves de cada dimensão e as colunas que o documento da fato aproveita.
_DIMENSOES = {
    "dim_tempo": "sk_tempo",
    "dim_local": "sk_local",
    "dim_faixa_etaria": "sk_faixa_etaria",
    "dim_escolaridade": "sk_escolaridade",
    "dim_perfil_demografico": "sk_perfil",
}


def nativo(v):
    """Valor do pandas/numpy como tipo nativo do Python; ausente (NaN, NA, NaT) vira `None`."""
    if v is None or v is pd.NA or v is pd.NaT:
        return None
    if hasattr(v, "item"):  # escalar do numpy
        v = v.item()
    if isinstance(v, float) and v != v:
        return None
    return v


def _inteiro(v):
    v = nativo(v)
    return None if v is None else int(v)


def _data(v):
    v = nativo(v)
    if v is None:
        return None
    return pd.Timestamp(v).to_pydatetime().replace(tzinfo=None)


def _booleano(v):
    v = nativo(v)
    return None if v is None else bool(v)


def fato_para_documentos(fato: pd.DataFrame, dims: dict[str, pd.DataFrame]) -> Iterator[dict]:
    """Uma linha da fato vira um documento com as dimensões embutidas (sem `_id`: o Mongo cria o seu).

    `dims` traz as cinco dimensões da Gold (`dim_tempo`, `dim_local`, `dim_faixa_etaria`,
    `dim_escolaridade` e `dim_perfil_demografico`). Quem chama pode passar a fato em pedaços para
    não manter todas as linhas da fato juntas na memória.
    """
    f = fato.drop(columns=["ano"], errors="ignore")  # o ano certo vem de dim_tempo
    for nome, chave in _DIMENSOES.items():
        f = f.merge(dims[nome], on=chave, how="left", validate="many_to_one")
    colunas = f.columns.tolist()
    for linha in f.itertuples(index=False, name=None):
        r = dict(zip(colunas, linha))
        yield {
            "tempo": {
                "ano": _inteiro(r["ano"]),
                "turno": _inteiro(r["nr_turno"]),
                "tipo": nativo(r["tipo_eleicao"]),
                "data": _data(r["data_turno"]),
            },
            "local": {
                "cod_tse": nativo(r["cd_municipio_tse"]),
                "cod_ibge": nativo(r["cd_municipio_ibge"]),
                "municipio": nativo(r["nm_municipio"]),
                "uf": nativo(r["sg_uf"]),
                "regiao": nativo(r["nm_regiao"]),
                "exterior": _booleano(r["exterior"]),
                "zona": _inteiro(r["nr_zona"]),
            },
            "perfil": {
                "faixa": nativo(r["ds_faixa_etaria"]),
                "faixa_agrupada": nativo(r["faixa_etaria_agrupada"]),
                "grupo_idade": nativo(r["grupo_idade"]),
                "escolaridade": nativo(r["ds_grau_escolaridade"]),
                "genero": nativo(r["ds_genero"]),
                "estado_civil": nativo(r["ds_estado_civil"]),
                "facultativo": _booleano(r["voto_facultativo"]),
            },
            "qt": {
                "aptos": _inteiro(r["qt_aptos"]),
                "comparecimento": _inteiro(r["qt_comparecimento"]),
                "abstencao": _inteiro(r["qt_abstencao"]),
                "comparec_facultativo": _inteiro(r["qt_comparec_facultativo"]),
                "abst_facultativo": _inteiro(r["qt_abst_facultativo"]),
            },
            "flags": {
                "tem_2o_turno": _booleano(r["tem_2o_turno"]),
                "inconsistente": _booleano(r["inconsistente"]),
                "perfil_implausivel": _booleano(r["perfil_implausivel"]),
            },
        }


def documentos_municipios(dim_local: pd.DataFrame, ibge: pd.DataFrame) -> Iterator[dict]:
    """Um documento por município com código IBGE: `_id` = código IBGE e o array `ibge` por ano.

    O exterior e o membro "não informado" não têm código IBGE, então não ganham documento. Nos
    documentos da fato esses locais têm `local.cod_ibge` nulo, e os pipelines tratam a ausência.
    `sk_local` fica como atributo para desempatar os quintis da C7 do mesmo jeito que o Spark e o
    Supabase (`ORDER BY populacao, sk_local`).
    """
    por_local = {sk: g for sk, g in ibge.sort_values("ano").groupby("sk_local")}
    for r in dim_local.itertuples(index=False):
        cod_ibge = nativo(r.cd_municipio_ibge)
        if cod_ibge is None:
            continue
        anos = por_local.get(r.sk_local)
        yield {
            "_id": cod_ibge,
            "sk_local": _inteiro(r.sk_local),
            "cod_tse": nativo(r.cd_municipio_tse),
            "municipio": nativo(r.nm_municipio),
            "uf": nativo(r.sg_uf),
            "regiao": nativo(r.nm_regiao),
            "ibge": []
            if anos is None
            else [
                {
                    "ano": _inteiro(x.ano),
                    "populacao": _inteiro(x.populacao),
                    "fonte_populacao": nativo(x.fonte_populacao),
                    "pib_mil_reais": _inteiro(x.pib_mil_reais),
                    "ano_pib": _inteiro(x.ano_pib),
                    "pib_per_capita": nativo(x.pib_per_capita),
                }
                for x in anos.itertuples(index=False)
            ],
        }


def documentos_agregada(df: pd.DataFrame) -> Iterator[dict]:
    """Uma agregada da Gold: um documento por linha, com os mesmos nomes de campo (nulos como `None`)."""
    colunas = df.columns.tolist()
    for linha in df.itertuples(index=False, name=None):
        yield {c: nativo(v) for c, v in zip(colunas, linha)}


__all__ = ["documentos_agregada", "documentos_municipios", "fato_para_documentos", "nativo"]

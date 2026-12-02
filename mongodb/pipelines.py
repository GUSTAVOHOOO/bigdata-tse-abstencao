"""Pipelines de agregação do MongoDB: as consultas C1 a C10 da Gold sobre `fato_celulas`.

Cada pipeline reproduz a semântica de `warehouse/consultas.sql` (e de `supabase/consultas.sql`):

- Toda taxa é Σ qt.abstencao / Σ qt.aptos DENTRO de um turno: o `$group` soma e o `$project` divide.
  Nunca há `$avg` de taxa e nenhum pipeline soma turnos (o turno está sempre na chave do `$group`).
- A regra do exterior é a das consultas SQL: o eleitorado do exterior (`local.exterior = true`) e o
  local "não informado" (sem `local.cod_tse`) ficam de fora de toda taxa.
- Os filtros (`anos`, `turno`, `ufs`, `faixas`) viram um único `$match`, sempre o PRIMEIRO estágio, para
  que os índices `{tempo.ano, ...}` sejam usados. As consultas definidas para o 1º turno (C2, C3, C4, C10)
  fixam `tempo.turno = 1` e a C9 usa os dois turnos; nelas o filtro `turno` não vale.
- O arredondamento é "meio para longe do zero" (como o `ROUND` do SQL), e não o "meio para o par" do
  `$round` do Mongo, para que o resultado bata com o do Spark e o do Supabase.

Uso: .venv/Scripts/python.exe -m mongodb.pipelines   (roda C1–C10, conta as linhas e grava os planos)
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Callable

import pandas as pd

AQUI = Path(__file__).resolve().parent
FATO = "fato_celulas"
MUNICIPIOS = "municipios"
PLANOS = ("C1", "C5", "C7")

# Código TSE de cada grau de escolaridade (o documento da fato guarda só o rótulo).
CODIGO_ESCOLARIDADE = {
    "ANALFABETO": 1,
    "LÊ E ESCREVE": 2,
    "ENSINO FUNDAMENTAL INCOMPLETO": 3,
    "ENSINO FUNDAMENTAL COMPLETO": 4,
    "ENSINO MÉDIO INCOMPLETO": 5,
    "ENSINO MÉDIO COMPLETO": 6,
    "SUPERIOR INCOMPLETO": 7,
    "SUPERIOR COMPLETO": 8,
}


# --------------------------------------------------------------------------------------------------
# Peças comuns
# --------------------------------------------------------------------------------------------------
def _match(filtros: dict | None, turno_fixo: int | list[int] | None = None, extra: dict | None = None) -> dict:
    """O `$match` de entrada: os filtros do painel mais a regra do exterior (a das consultas SQL)."""
    f = filtros or {}
    cond: dict = {}
    if f.get("anos"):
        cond["tempo.ano"] = {"$in": list(f["anos"])}
    if turno_fixo is not None:
        cond["tempo.turno"] = turno_fixo if isinstance(turno_fixo, int) else {"$in": list(turno_fixo)}
    elif f.get("turno") is not None:
        cond["tempo.turno"] = f["turno"]
    if f.get("ufs"):
        cond["local.uf"] = {"$in": list(f["ufs"])}
    if f.get("faixas"):
        cond["perfil.faixa"] = {"$in": list(f["faixas"])}
    cond["local.exterior"] = False
    cond["local.cod_tse"] = {"$ne": None}  # o membro "não informado" (sk_local = 0) não tem código
    cond.update(extra or {})
    return {"$match": cond}


def _soma(campo: str) -> dict:
    return {"$sum": f"$qt.{campo}"}


def _soma_se(condicao: dict, campo: str) -> dict:
    return {"$sum": {"$cond": [condicao, f"$qt.{campo}", 0]}}


def _arredonda(expr, casas: int) -> dict:
    """Arredonda para `casas` decimais com o meio indo para longe do zero (como o ROUND do SQL)."""
    f = 10**casas
    return {
        "$divide": [
            {
                "$multiply": [
                    {"$cond": [{"$lt": [expr, 0]}, -1, 1]},
                    {"$floor": {"$add": [{"$multiply": [{"$abs": expr}, f]}, 0.5]}},
                ]
            },
            f,
        ]
    }


def _razao(num, den, casas: int = 6) -> dict:
    """`ROUND(num / NULLIF(den, 0), casas)`: nula quando o denominador é zero."""
    return {"$cond": [{"$gt": [den, 0]}, _arredonda({"$divide": [num, den]}, casas), None]}


def _micro(taxa) -> dict:
    """A taxa de 6 casas como inteiro (milionésimos), para diferenciar sem erro de ponto flutuante."""
    return {"$round": [{"$multiply": [taxa, 1_000_000]}, 0]}


def _variacao_pp(taxa, anterior) -> dict:
    """`ROUND(100 * (taxa - anterior), 2)`, nula se algum lado for nulo; diferença feita em inteiros."""
    diferenca_micro = {"$subtract": [_micro(taxa), _micro(anterior)]}
    return {
        "$cond": [
            {"$or": [{"$eq": [taxa, None]}, {"$eq": [anterior, None]}]},
            None,
            {"$divide": [_arredonda({"$divide": [diferenca_micro, 100]}, 0), 100]},
        ]
    }


def _ordem(*campos: str) -> dict:
    return {"$sort": {c: 1 for c in campos}}


# --------------------------------------------------------------------------------------------------
# C1 a C6
# --------------------------------------------------------------------------------------------------
def c1(filtros: dict | None = None) -> list[dict]:
    """C1: taxa de abstenção por eleição e turno."""
    return [
        _match(filtros),
        {
            "$group": {
                "_id": {"ano": "$tempo.ano", "nr_turno": "$tempo.turno", "tipo_eleicao": "$tempo.tipo"},
                "qt_aptos": _soma("aptos"),
                "qt_abstencao": _soma("abstencao"),
            }
        },
        {
            "$project": {
                "_id": 0,
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "tipo_eleicao": "$_id.tipo_eleicao",
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": _razao("$qt_abstencao", "$qt_aptos"),
            }
        },
        _ordem("ano", "nr_turno"),
    ]


def c2(filtros: dict | None = None) -> list[dict]:
    """C2: eleições gerais × municipais (1º turno), com a variação sobre a eleição anterior do mesmo tipo."""
    return [
        _match(filtros, turno_fixo=1),
        {
            "$group": {
                "_id": {"tipo_eleicao": "$tempo.tipo", "ano": "$tempo.ano", "nr_turno": "$tempo.turno"},
                "qt_aptos": _soma("aptos"),
                "qt_abstencao": _soma("abstencao"),
            }
        },
        {
            "$project": {
                "_id": 0,
                "tipo_eleicao": "$_id.tipo_eleicao",
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": _razao("$qt_abstencao", "$qt_aptos"),
            }
        },
        {
            "$setWindowFields": {
                "partitionBy": "$tipo_eleicao",
                "sortBy": {"ano": 1},
                "output": {"taxa_anterior": {"$shift": {"output": "$taxa_abstencao", "by": -1}}},
            }
        },
        {
            "$project": {
                "tipo_eleicao": 1,
                "ano": 1,
                "nr_turno": 1,
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": 1,
                "variacao_pp_eleicao_anterior": _variacao_pp("$taxa_abstencao", "$taxa_anterior"),
            }
        },
        _ordem("tipo_eleicao", "ano"),
    ]


def c3(filtros: dict | None = None) -> list[dict]:
    """C3: faixa etária e peso do voto facultativo (1º turno)."""
    facultativo = {"$eq": ["$perfil.facultativo", True]}  # nulo conta como não facultativo, como no CASE WHEN
    return [
        _match(filtros, turno_fixo=1),
        {
            "$group": {
                "_id": {"ano": "$tempo.ano", "nr_turno": "$tempo.turno", "faixa": "$perfil.faixa_agrupada"},
                "qt_aptos": _soma("aptos"),
                "qt_abstencao": _soma("abstencao"),
                "aptos_facultativo": _soma_se(facultativo, "aptos"),
                "abstencao_facultativo": _soma_se(facultativo, "abstencao"),
            }
        },
        {
            "$project": {
                "_id": 0,
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "faixa_etaria_agrupada": "$_id.faixa",
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": _razao("$qt_abstencao", "$qt_aptos"),
                "peso_facultativo_aptos": _razao("$aptos_facultativo", "$qt_aptos"),
                "peso_facultativo_abstencoes": _razao("$abstencao_facultativo", "$qt_abstencao"),
            }
        },
        _ordem("ano", "faixa_etaria_agrupada"),
    ]


def c4(filtros: dict | None = None) -> list[dict]:
    """C4: gradiente de escolaridade (1º turno). O código do grau vem de `CODIGO_ESCOLARIDADE`."""
    codigo = {
        "$switch": {
            "branches": [
                {"case": {"$eq": ["$_id.escolaridade", rotulo]}, "then": cd}
                for rotulo, cd in CODIGO_ESCOLARIDADE.items()
            ],
            "default": None,
        }
    }
    return [
        _match(filtros, turno_fixo=1),
        {
            "$group": {
                "_id": {"ano": "$tempo.ano", "nr_turno": "$tempo.turno", "escolaridade": "$perfil.escolaridade"},
                "qt_aptos": _soma("aptos"),
                "qt_abstencao": _soma("abstencao"),
            }
        },
        {
            "$project": {
                "_id": 0,
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "cd_grau_escolaridade": codigo,
                "ds_grau_escolaridade": "$_id.escolaridade",
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": _razao("$qt_abstencao", "$qt_aptos"),
            }
        },
        _ordem("ano", "cd_grau_escolaridade"),
    ]


def c5(filtros: dict | None = None) -> list[dict]:
    """C5: ranking das UFs por eleição e turno (`$rank`: empate divide a posição, como o RANK do SQL)."""
    return [
        _match(filtros),
        {
            "$group": {
                "_id": {"ano": "$tempo.ano", "nr_turno": "$tempo.turno", "sg_uf": "$local.uf"},
                "qt_aptos": _soma("aptos"),
                "qt_abstencao": _soma("abstencao"),
            }
        },
        {
            "$project": {
                "_id": 0,
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "sg_uf": "$_id.sg_uf",
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": _razao("$qt_abstencao", "$qt_aptos"),
            }
        },
        {"$match": {"taxa_abstencao": {"$ne": None}}},
        {
            "$setWindowFields": {
                "partitionBy": {"ano": "$ano", "nr_turno": "$nr_turno"},
                "sortBy": {"taxa_abstencao": -1},
                "output": {"posicao": {"$rank": {}}},
            }
        },
        {
            "$project": {
                "_id": 0,
                "ano": 1,
                "nr_turno": 1,
                "posicao": 1,
                "sg_uf": 1,
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": 1,
            }
        },
        {"$sort": {"ano": 1, "nr_turno": 1, "posicao": 1, "sg_uf": 1}},
    ]


def c6(filtros: dict | None = None) -> list[dict]:
    """C6: taxa de cada região e a distância para o país (a taxa nacional é a razão das somas do turno)."""
    janela = {"partitionBy": {"ano": "$ano", "nr_turno": "$nr_turno"}}
    return [
        _match(filtros),
        {
            "$group": {
                "_id": {"ano": "$tempo.ano", "nr_turno": "$tempo.turno", "nm_regiao": "$local.regiao"},
                "qt_aptos": _soma("aptos"),
                "qt_abstencao": _soma("abstencao"),
            }
        },
        {
            "$project": {
                "_id": 0,
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "nm_regiao": "$_id.nm_regiao",
                "qt_aptos": 1,
                "qt_abstencao": 1,
            }
        },
        {
            "$setWindowFields": {
                **janela,
                "output": {
                    "aptos_pais": {"$sum": "$qt_aptos", "window": {"documents": ["unbounded", "unbounded"]}},
                    "abstencao_pais": {"$sum": "$qt_abstencao", "window": {"documents": ["unbounded", "unbounded"]}},
                },
            }
        },
        {
            "$project": {
                "ano": 1,
                "nr_turno": 1,
                "nm_regiao": 1,
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": _razao("$qt_abstencao", "$qt_aptos"),
                "taxa_nacional": _razao("$abstencao_pais", "$aptos_pais"),
            }
        },
        {
            "$project": {
                "ano": 1,
                "nr_turno": 1,
                "nm_regiao": 1,
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": 1,
                "taxa_nacional": 1,
                "dif_pp_nacional": _variacao_pp("$taxa_abstencao", "$taxa_nacional"),
            }
        },
        _ordem("ano", "nr_turno", "nm_regiao"),
    ]


# --------------------------------------------------------------------------------------------------
# C7: quintis de população e de PIB per capita
# --------------------------------------------------------------------------------------------------
# Os dois critérios da C7: o campo do IBGE e a condição para o município entrar na classificação.
# População só vale se for maior que zero; o PIB per capita, se não for nulo (como no SQL).
_CRITERIOS_C7 = {
    "populacao": lambda campo: {"$gt": [campo, 0]},
    "pib_per_capita": lambda campo: {"$gt": [campo, None]},
}


def _ramo_c7(criterio: str, por_ano: dict | None) -> list[dict]:
    """Um critério da C7: classifica os municípios do país em quintis e soma a fato de cada quintil.

    O `$unionWith` traz uma linha por município-ano de TODO o país, sem os filtros (como o
    `ibge_municipio_ano` inteiro do SQL), já com o quintil: dentro dele, o `$setWindowFields` ordena por
    (valor, `sk_local`) e a soma acumulada de 1 é a posição na ordem do NTILE. O `$group` seguinte junta
    cada município da fato com o seu quintil. Assim a ordenação só vê os municípios, nunca as linhas da
    fato: o Atlas M0 limita a ordenação de cada estágio a 32 MB e ignora `allowDiskUse`.
    """
    campo = "populacao" if criterio == "populacao" else "pib_per_capita"
    valido = _CRITERIOS_C7[criterio]
    n = "$n_municipios"
    base = {"$floor": {"$divide": [n, 5]}}
    maior = {"$add": [base, 1]}
    extras = {"$mod": [n, 5]}
    referencia: list[dict] = [{"$unwind": "$ibge"}]
    if por_ano:
        referencia.append({"$match": {"ibge.ano": por_ano}})
    referencia += [
        {"$match": {"$expr": valido(f"$ibge.{campo}")}},
        {"$project": {"_id": 0, "ano": "$ibge.ano", "sk_local": 1, "chave": f"$ibge.{campo}"}},
        {
            "$setWindowFields": {
                "partitionBy": "$ano",
                "sortBy": {"chave": 1, "sk_local": 1},
                "output": {
                    "posicao": {"$sum": 1, "window": {"documents": ["unbounded", "current"]}},
                    "n_municipios": {"$sum": 1, "window": {"documents": ["unbounded", "unbounded"]}},
                },
            }
        },
        {
            # NTILE(5): com n linhas, os `n mod 5` primeiros quintis ficam com uma linha a mais.
            "$project": {
                "ano": 1,
                "sk_local": 1,
                "quintil": {
                    "$toInt": {
                        "$cond": [
                            {"$lte": ["$posicao", {"$multiply": [extras, maior]}]},
                            {"$ceil": {"$divide": ["$posicao", maior]}},
                            {
                                "$add": [
                                    extras,
                                    {
                                        "$ceil": {
                                            "$divide": [{"$subtract": ["$posicao", {"$multiply": [extras, maior]}]}, base]
                                        }
                                    },
                                ]
                            },
                        ]
                    }
                },
            }
        },
    ]
    return [
        {"$match": {"$expr": valido(f"$ibge_ano.{campo}")}},
        {
            "$project": {
                "ano": 1,
                "sk_local": 1,
                "linha": {"nr_turno": "$nr_turno", "qt_aptos": "$qt_aptos", "qt_abstencao": "$qt_abstencao"},
            }
        },
        {"$unionWith": {"coll": MUNICIPIOS, "pipeline": referencia}},
        {
            "$group": {
                "_id": {"ano": "$ano", "sk_local": "$sk_local"},
                "quintil": {"$max": "$quintil"},  # só a linha de referência tem quintil
                "linhas": {"$push": "$linha"},  # só as linhas da fato têm `linha`
            }
        },
        {"$unwind": "$linhas"},
        {
            "$group": {
                "_id": {"ano": "$_id.ano", "nr_turno": "$linhas.nr_turno", "quintil": "$quintil"},
                "municipios": {"$sum": 1},
                "qt_aptos": {"$sum": "$linhas.qt_aptos"},
                "qt_abstencao": {"$sum": "$linhas.qt_abstencao"},
            }
        },
        {"$addFields": {"criterio": {"$literal": criterio}}},
    ]


def c7(filtros: dict | None = None) -> list[dict]:
    """C7: taxa por quintil de população e de PIB per capita (1 = menor), igual ao `NTILE(5)` do SQL.

    1. `$group` soma a fato por eleição, turno e município; 2. `$lookup` em `municipios` traz o IBGE do
    ano da eleição (o exterior e os municípios sem IBGE saem aqui, como no JOIN do SQL); 3. um `$facet`
    com um ramo por critério (`_ramo_c7`) classifica e soma por quintil; 4. o `$project` final divide.
    Os empates seguem o desempate do SQL (`sk_local`), então o resultado é o do Spark; `$bucketAuto` não
    foi usado porque não dá esse desempate.
    """
    por_ano = {"$in": list(filtros["anos"])} if (filtros or {}).get("anos") else None
    return [
        _match(filtros, extra={"local.cod_ibge": {"$ne": None}}),
        {
            "$group": {
                "_id": {"ano": "$tempo.ano", "nr_turno": "$tempo.turno", "cod_ibge": "$local.cod_ibge"},
                "qt_aptos": _soma("aptos"),
                "qt_abstencao": _soma("abstencao"),
            }
        },
        {
            "$lookup": {
                "from": MUNICIPIOS,
                "localField": "_id.cod_ibge",
                "foreignField": "_id",
                "let": {"ano": "$_id.ano"},
                "pipeline": [
                    {
                        "$project": {
                            "_id": 0,
                            "sk_local": 1,
                            "ibge": {"$filter": {"input": "$ibge", "as": "i", "cond": {"$eq": ["$$i.ano", "$$ano"]}}},
                        }
                    }
                ],
                "as": "m",
            }
        },
        {"$unwind": "$m"},  # a ausência do município tira a linha, como o JOIN do SQL
        {"$unwind": "$m.ibge"},  # e a falta do IBGE do ano também
        {
            "$project": {
                "_id": 0,
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "sk_local": "$m.sk_local",
                "ibge_ano": "$m.ibge",
                "qt_aptos": 1,
                "qt_abstencao": 1,
            }
        },
        {"$facet": {criterio: _ramo_c7(criterio, por_ano) for criterio in _CRITERIOS_C7}},
        {"$project": {"linhas": {"$concatArrays": [f"${c}" for c in _CRITERIOS_C7]}}},
        {"$unwind": "$linhas"},
        {"$replaceRoot": {"newRoot": "$linhas"}},
        {
            "$project": {
                "_id": 0,
                "criterio": 1,
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "quintil": "$_id.quintil",
                "municipios": 1,
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": _razao("$qt_abstencao", "$qt_aptos"),
            }
        },
        _ordem("criterio", "ano", "nr_turno", "quintil"),
    ]


# --------------------------------------------------------------------------------------------------
# C8 a C10
# --------------------------------------------------------------------------------------------------
def c8(filtros: dict | None = None) -> list[dict]:
    """C8: os 10 municípios com maior taxa por eleição e turno."""
    return [
        _match(filtros),
        {
            "$group": {
                "_id": {
                    "ano": "$tempo.ano",
                    "nr_turno": "$tempo.turno",
                    "cod_tse": "$local.cod_tse",
                    "sg_uf": "$local.uf",
                    "nm_municipio": "$local.municipio",
                },
                "qt_aptos": _soma("aptos"),
                "qt_abstencao": _soma("abstencao"),
            }
        },
        {
            "$project": {
                "_id": 0,
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "cod_tse": "$_id.cod_tse",
                "sg_uf": "$_id.sg_uf",
                "nm_municipio": "$_id.nm_municipio",
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": _razao("$qt_abstencao", "$qt_aptos"),
            }
        },
        {"$match": {"taxa_abstencao": {"$ne": None}}},
        {
            # `$topN` guarda só 10 por turno (uma ordenação completa estouraria os 32 MB do M0). O desempate
            # é o código TSE, que ordena como o `sk_local` do SQL.
            "$group": {
                "_id": {"ano": "$ano", "nr_turno": "$nr_turno"},
                "melhores": {
                    "$topN": {
                        "n": 10,
                        "sortBy": {"taxa_abstencao": -1, "cod_tse": 1, "sg_uf": 1},
                        "output": {
                            "sg_uf": "$sg_uf",
                            "nm_municipio": "$nm_municipio",
                            "qt_aptos": "$qt_aptos",
                            "qt_abstencao": "$qt_abstencao",
                            "taxa_abstencao": "$taxa_abstencao",
                        },
                    }
                },
            }
        },
        {"$unwind": {"path": "$melhores", "includeArrayIndex": "indice"}},
        {
            "$project": {
                "_id": 0,
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "posicao": {"$add": ["$indice", 1]},
                "sg_uf": "$melhores.sg_uf",
                "nm_municipio": "$melhores.nm_municipio",
                "qt_aptos": "$melhores.qt_aptos",
                "qt_abstencao": "$melhores.qt_abstencao",
                "taxa_abstencao": "$melhores.taxa_abstencao",
            }
        },
        _ordem("ano", "nr_turno", "posicao"),
    ]


def c9(filtros: dict | None = None) -> list[dict]:
    """C9: variação da abstenção do 1º para o 2º turno por UF, nos municípios com 2º turno."""
    primeiro = {"$eq": ["$tempo.turno", 1]}
    segundo = {"$eq": ["$tempo.turno", 2]}
    return [
        _match(filtros, turno_fixo=[1, 2], extra={"flags.tem_2o_turno": True}),
        {
            "$group": {
                "_id": {"ano": "$tempo.ano", "sg_uf": "$local.uf"},
                "linhas_1": {"$sum": {"$cond": [primeiro, 1, 0]}},
                "linhas_2": {"$sum": {"$cond": [segundo, 1, 0]}},
                "aptos_1": _soma_se(primeiro, "aptos"),
                "aptos_2": _soma_se(segundo, "aptos"),
                "abstencao_1": _soma_se(primeiro, "abstencao"),
                "abstencao_2": _soma_se(segundo, "abstencao"),
            }
        },
        {"$match": {"linhas_1": {"$gt": 0}, "linhas_2": {"$gt": 0}}},  # a UF precisa ter os dois turnos
        {
            "$project": {
                "_id": 0,
                "ano": "$_id.ano",
                "sg_uf": "$_id.sg_uf",
                "qt_aptos_1o_turno": "$aptos_1",
                "qt_aptos_2o_turno": "$aptos_2",
                "taxa_1o_turno": _razao("$abstencao_1", "$aptos_1"),
                "taxa_2o_turno": _razao("$abstencao_2", "$aptos_2"),
            }
        },
        {
            "$addFields": {
                "variacao_pp": _variacao_pp("$taxa_2o_turno", "$taxa_1o_turno"),
            }
        },
        _ordem("ano", "sg_uf"),
    ]


def c10(filtros: dict | None = None) -> list[dict]:
    """C10: variação entre eleições do mesmo tipo, por UF (1º turno), com o ano e a taxa anteriores."""
    return [
        _match(filtros, turno_fixo=1),
        {
            "$group": {
                "_id": {"tipo_eleicao": "$tempo.tipo", "ano": "$tempo.ano", "nr_turno": "$tempo.turno", "sg_uf": "$local.uf"},
                "qt_aptos": _soma("aptos"),
                "qt_abstencao": _soma("abstencao"),
            }
        },
        {
            "$project": {
                "_id": 0,
                "tipo_eleicao": "$_id.tipo_eleicao",
                "sg_uf": "$_id.sg_uf",
                "ano": "$_id.ano",
                "nr_turno": "$_id.nr_turno",
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": _razao("$qt_abstencao", "$qt_aptos"),
            }
        },
        {
            "$setWindowFields": {
                "partitionBy": {"tipo_eleicao": "$tipo_eleicao", "sg_uf": "$sg_uf"},
                "sortBy": {"ano": 1},
                "output": {
                    "ano_anterior": {"$shift": {"output": "$ano", "by": -1}},
                    "taxa_anterior": {"$shift": {"output": "$taxa_abstencao", "by": -1}},
                },
            }
        },
        {"$addFields": {"variacao_pp": _variacao_pp("$taxa_abstencao", "$taxa_anterior")}},
        _ordem("tipo_eleicao", "sg_uf", "ano"),
    ]


PIPELINES: dict[str, Callable[[dict], list[dict]]] = {
    "C1": c1,
    "C2": c2,
    "C3": c3,
    "C4": c4,
    "C5": c5,
    "C6": c6,
    "C7": c7,
    "C8": c8,
    "C9": c9,
    "C10": c10,
}

# Colunas de cada resultado, com os nomes das consultas SQL, para que Spark, Supabase e Mongo se comparem direto.
COLUNAS: dict[str, list[str]] = {
    "C1": ["ano", "nr_turno", "tipo_eleicao", "qt_aptos", "qt_abstencao", "taxa_abstencao"],
    "C2": ["tipo_eleicao", "ano", "nr_turno", "qt_aptos", "qt_abstencao", "taxa_abstencao", "variacao_pp_eleicao_anterior"],
    "C3": [
        "ano", "nr_turno", "faixa_etaria_agrupada", "qt_aptos", "qt_abstencao", "taxa_abstencao",
        "peso_facultativo_aptos", "peso_facultativo_abstencoes",
    ],
    "C4": ["ano", "nr_turno", "cd_grau_escolaridade", "ds_grau_escolaridade", "qt_aptos", "qt_abstencao", "taxa_abstencao"],
    "C5": ["ano", "nr_turno", "posicao", "sg_uf", "qt_aptos", "qt_abstencao", "taxa_abstencao"],
    "C6": ["ano", "nr_turno", "nm_regiao", "qt_aptos", "qt_abstencao", "taxa_abstencao", "taxa_nacional", "dif_pp_nacional"],
    "C7": ["criterio", "ano", "nr_turno", "quintil", "municipios", "qt_aptos", "qt_abstencao", "taxa_abstencao"],
    "C8": ["ano", "nr_turno", "posicao", "sg_uf", "nm_municipio", "qt_aptos", "qt_abstencao", "taxa_abstencao"],
    "C9": [
        "ano", "sg_uf", "qt_aptos_1o_turno", "qt_aptos_2o_turno", "taxa_1o_turno", "taxa_2o_turno", "variacao_pp",
    ],
    "C10": [
        "tipo_eleicao", "sg_uf", "ano", "nr_turno", "qt_aptos", "qt_abstencao", "taxa_abstencao",
        "ano_anterior", "taxa_anterior", "variacao_pp",
    ],
}


def executar(db, nome: str, filtros: dict | None = None) -> pd.DataFrame:
    """Roda o pipeline `nome` (C1 a C10) sobre `fato_celulas` e devolve um DataFrame com as colunas do SQL."""
    pipeline = PIPELINES[nome](filtros or {})
    linhas = list(db[FATO].aggregate(pipeline, allowDiskUse=True))
    return pd.DataFrame(linhas, columns=COLUNAS[nome])


def plano(db, nome: str, filtros: dict | None = None) -> dict:
    """`explain("executionStats")` do pipeline, sem informação de conexão (host, porta, tokens de cluster)."""
    pipeline = PIPELINES[nome](filtros or {})
    resposta = db.command(
        {"explain": {"aggregate": FATO, "pipeline": pipeline, "cursor": {}, "allowDiskUse": True}, "verbosity": "executionStats"}
    )
    return _sem_conexao(resposta)


_CHAVES_DE_CONEXAO = {"host", "port", "$clusterTime", "operationTime", "signature", "$configServerState", "serverInfo"}


def _sem_conexao(obj):
    """Remove do JSON do explain tudo que identifica o servidor (host, porta, assinaturas do cluster)."""
    if isinstance(obj, dict):
        return {k: _sem_conexao(v) for k, v in obj.items() if k not in _CHAVES_DE_CONEXAO}
    if isinstance(obj, list):
        return [_sem_conexao(v) for v in obj]
    return obj


def estagios(obj, achado: list[str] | None = None) -> list[str]:
    """Todos os `stage` de um plano (para conferir `IXSCAN`)."""
    achado = [] if achado is None else achado
    if isinstance(obj, dict):
        if "stage" in obj and isinstance(obj["stage"], str):
            achado.append(obj["stage"])
        for v in obj.values():
            estagios(v, achado)
    elif isinstance(obj, list):
        for v in obj:
            estagios(v, achado)
    return achado


def gravar_planos(db, pasta: Path = AQUI / "explain", filtros: dict | None = None) -> dict[str, list[str]]:
    """Grava `explain/<C>.json` para C1, C5 e C7 e devolve os estágios do plano vencedor de cada um."""
    filtros = filtros if filtros is not None else {"anos": [2022], "turno": 1}
    pasta.mkdir(parents=True, exist_ok=True)
    resumo = {}
    for nome in PLANOS:
        p = plano(db, nome, filtros)
        p = {"consulta": nome, "filtros": filtros, **p}
        (pasta / f"{nome}.json").write_text(json.dumps(p, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
        resumo[nome] = estagios(p.get("stages", [{}])[0] if "stages" in p else p)
    return resumo


def main() -> None:
    import os

    from dotenv import load_dotenv
    from pymongo import MongoClient

    load_dotenv(AQUI.parent / ".env")
    cliente = MongoClient(os.environ["MONGODB_URI"], serverSelectionTimeoutMS=20000)
    db = cliente[os.environ["MONGODB_DB"]]
    for nome in PIPELINES:
        t = time.perf_counter()
        n = len(executar(db, nome))
        print(f"{nome}: {n:,} linhas em {time.perf_counter() - t:.2f} s", flush=True)
    resumo = gravar_planos(db)
    for nome, st in resumo.items():
        print(f"{nome}: estágios do plano = {sorted(set(st))}")
    cliente.close()


if __name__ == "__main__":
    main()

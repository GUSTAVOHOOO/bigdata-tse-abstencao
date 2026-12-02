"""As cinco consultas do painel, escritas uma vez e traduzidas para SQL (Supabase) e para pipeline (MongoDB).

Regras que valem para todas (ADR 0001 e a revisão de foco 3):

- Os filtros entram NA consulta: o SQL leva `%s` e os valores vão à parte (nunca f-string com valor do
  usuário; só nomes de coluna de uma lista fixa entram no texto), e o pipeline começa por um `$match`.
- O turno é obrigatório e único. A taxa é sempre Σ abstenção / Σ aptos dentro desse turno, porque os aptos
  se repetem entre o 1º e o 2º turno. Nunca há média de taxas.
- O eleitorado do exterior e o local "não informado" ficam fora de toda taxa, como nas consultas C1–C10.
- Quando o filtro permite, a consulta lê as agregadas, calculadas na base COMPLETA. A agregada por UF não
  tem faixa etária; então, se o filtro de faixa estiver ligado, a consulta lê a amostra de 1% (`fato_recorte`
  no Supabase, `fato_celulas` no Mongo) e a tela avisa que os números são estimativas. A agregada de perfil
  não tem UF nem região: esses filtros também mandam o perfil para a amostra.
"""
from __future__ import annotations

from dataclasses import dataclass

from mongodb.pipelines import _razao, _variacao_pp  # taxa de 6 casas, meio para longe do zero, igual ao ROUND do SQL

CONSULTAS = ("indicadores", "serie", "mapa_uf", "perfil", "ranking_uf")
ANOS_ANTES = 4  # a variação compara com a eleição anterior do mesmo tipo (geral ↔ geral, municipal ↔ municipal)

# Rótulos do TSE (dim_faixa_etaria.ds_faixa_etaria) de cada faixa agrupada. O Mongo guarda o rótulo do TSE
# em `perfil.faixa` (não a faixa agrupada), então o filtro de faixa sempre manda rótulos.
FAIXAS_POR_GRUPO: dict[str, list[str]] = {
    "16–17": ["16 ANOS", "17 ANOS"],
    "18–24": ["18 ANOS", "19 ANOS", "20 ANOS", "21 A 24 ANOS"],
    "25–34": ["25 A 29 ANOS", "30 A 34 ANOS"],
    "35–44": ["35 A 39 ANOS", "40 A 44 ANOS"],
    "45–59": ["45 A 49 ANOS", "50 A 54 ANOS", "55 A 59 ANOS"],
    "60–69": ["60 A 64 ANOS", "65 A 69 ANOS"],
    "70+": ["70 A 74 ANOS", "75 A 79 ANOS", "80 A 84 ANOS", "85 A 89 ANOS", "90 A 94 ANOS", "95 A 99 ANOS",
            "100 ANOS OU MAIS"],
    "NÃO INFORMADO": ["NÃO INFORMADO"],
}

MEDIDAS = ["qt_aptos", "qt_abstencao", "taxa_abstencao"]


@dataclass(frozen=True)
class _Plano:
    """O que cada consulta devolve: as colunas de agrupamento e a tabela das agregadas que a atende."""

    dimensoes: tuple[str, ...]  # chaves lógicas: ano, tipo, uf, faixa_agrupada
    agregada: str  # tabela das agregadas completas
    com_anterior: bool = False  # puxa ANOS_ANTES anos a mais, para calcular a variação
    com_posicao: bool = False  # acrescenta o RANK por ano


PLANOS: dict[str, _Plano] = {
    "indicadores": _Plano(("ano", "tipo"), "agg_uf_eleicao_turno", com_anterior=True),
    "serie": _Plano(("ano", "tipo"), "agg_uf_eleicao_turno"),
    "mapa_uf": _Plano(("ano", "uf"), "agg_uf_eleicao_turno"),
    "ranking_uf": _Plano(("ano", "uf"), "agg_uf_eleicao_turno", com_posicao=True),
    "perfil": _Plano(("ano", "faixa_agrupada"), "agg_perfil_eleicao"),
}
NOME_COLUNA = {"ano": "ano", "tipo": "tipo_eleicao", "uf": "sg_uf", "faixa_agrupada": "faixa_etaria_agrupada"}

# Colunas devolvidas (a ordem é a do DataFrame) e chaves de alinhamento para `benchmarks.validar_consultas.comparar`
COLUNAS: dict[str, list[str]] = {}
CHAVES: dict[str, list[str]] = {}
for _c, _p in PLANOS.items():
    _dim = [NOME_COLUNA[d] for d in _p.dimensoes]
    COLUNAS[_c] = ["ano", "posicao", *_dim[1:], *MEDIDAS] if _p.com_posicao else [*_dim, *MEDIDAS]
    if _p.com_anterior:
        COLUNAS[_c].append("variacao_pp")  # pontos percentuais contra a eleição anterior do mesmo tipo
    CHAVES[_c] = list(_dim)


def usa_amostra(consulta: str, filtros) -> bool:
    """Verdadeiro quando as agregadas completas não atendem os filtros e a consulta lê a amostra de 1%."""
    if filtros.faixas:
        return True
    return consulta == "perfil" and bool(filtros.ufs or filtros.regioes)


def _janela(consulta: str, filtros) -> tuple[int, int]:
    ini, fim = int(filtros.anos[0]), int(filtros.anos[1])
    return (ini - ANOS_ANTES if PLANOS[consulta].com_anterior else ini), fim


# --------------------------------------------------------------------------------------------------
# SQL (Supabase)
# --------------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class _Rota:
    """Como uma tabela do Postgres responde: de onde sai cada coluna (nomes fixos, nunca valores do usuário)."""

    de: str
    ano: str
    turno: str
    exterior: str
    colunas: dict[str, str]
    aptos: str
    abstencao: str
    uf: str | None = None
    regiao: str | None = None
    faixa: str | None = None


_AMOSTRA = _Rota(
    de=(
        "dw.fato_recorte f "
        "JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo "
        "JOIN dw.dim_local l ON f.sk_local = l.sk_local"
    ),
    ano="f.ano",
    turno="t.nr_turno",
    exterior="l.exterior = FALSE AND l.sk_local <> 0",
    colunas={"ano": "f.ano", "tipo": "t.tipo_eleicao", "uf": "l.sg_uf", "faixa_agrupada": "fe.faixa_etaria_agrupada"},
    aptos="f.qt_aptos",
    abstencao="f.qt_abstencao",
    uf="l.sg_uf",
    regiao="l.nm_regiao",
    faixa="fe.ds_faixa_etaria",
)
_JUNTA_FAIXA = " JOIN dw.dim_faixa_etaria fe ON f.sk_faixa_etaria = fe.sk_faixa_etaria"  # só quando a consulta usa a faixa
_AGG_UF = _Rota(
    de="dw.agg_uf_eleicao_turno",
    ano="ano",
    turno="nr_turno",
    exterior="exterior = FALSE",
    colunas={"ano": "ano", "tipo": "tipo_eleicao", "uf": "sg_uf"},
    aptos="qt_aptos",
    abstencao="qt_abstencao",
    uf="sg_uf",
    regiao="nm_regiao",
)
_AGG_PERFIL = _Rota(
    de="dw.agg_perfil_eleicao",
    ano="ano",
    turno="nr_turno",
    exterior="exterior = FALSE",
    colunas={"ano": "ano", "tipo": "tipo_eleicao", "faixa_agrupada": "faixa_etaria_agrupada"},
    aptos="qt_aptos",
    abstencao="qt_abstencao",
)


def montar_sql(consulta: str, filtros) -> tuple[str, list]:
    """O SQL da consulta e a lista de parâmetros, na ordem dos `%s`. O valor do usuário nunca entra no texto."""
    plano = PLANOS[consulta]
    if usa_amostra(consulta, filtros):
        rota = _AMOSTRA
    else:
        rota = _AGG_PERFIL if plano.agregada == "agg_perfil_eleicao" else _AGG_UF
    ini, fim = _janela(consulta, filtros)
    onde = [f"{rota.ano} BETWEEN %s AND %s", f"{rota.turno} = %s", rota.exterior]
    params: list = [ini, fim, int(filtros.turno)]
    for coluna, valores in ((rota.uf, filtros.ufs), (rota.regiao, filtros.regioes), (rota.faixa, filtros.faixas)):
        if valores:
            onde.append(f"{coluna} = ANY(%s)")
            params.append(list(valores))
    chaves = [(NOME_COLUNA[d], rota.colunas[d]) for d in plano.dimensoes]
    de = rota.de + (_JUNTA_FAIXA if rota is _AMOSTRA and (filtros.faixas or "faixa_agrupada" in plano.dimensoes) else "")
    selecao = ", ".join(f"{expr} AS {nome}" for nome, expr in chaves)
    grupo = ", ".join(expr for _, expr in chaves)
    soma_aptos, soma_abst = f"SUM({rota.aptos})::bigint", f"SUM({rota.abstencao})::bigint"
    base = (
        f"SELECT {selecao}, {soma_aptos} AS qt_aptos, {soma_abst} AS qt_abstencao, "
        f"ROUND(1.0 * {soma_abst} / NULLIF({soma_aptos}, 0), 6) AS taxa_abstencao "
        f"FROM {de} WHERE {' AND '.join(onde)} GROUP BY {grupo}"
    )
    if plano.com_posicao:
        sql = (
            f"WITH g AS ({base}) "
            "SELECT ano, RANK() OVER (PARTITION BY ano ORDER BY taxa_abstencao DESC)::integer AS posicao, "
            "sg_uf, qt_aptos, qt_abstencao, taxa_abstencao FROM g WHERE taxa_abstencao IS NOT NULL "
            "ORDER BY ano, posicao, sg_uf"
        )
    elif plano.com_anterior:
        # a janela traz ANOS_ANTES anos a mais só para achar a eleição anterior; o resultado fica no período
        sql = (
            f"WITH g AS ({base}) "
            "SELECT a.ano, a.tipo_eleicao, a.qt_aptos, a.qt_abstencao, a.taxa_abstencao, "
            "ROUND(100 * (a.taxa_abstencao - p.taxa_abstencao), 2) AS variacao_pp "
            f"FROM g a LEFT JOIN g p ON p.tipo_eleicao = a.tipo_eleicao AND p.ano = a.ano - {ANOS_ANTES} "
            "WHERE a.ano >= %s ORDER BY a.ano, a.tipo_eleicao"
        )
        params.append(int(filtros.anos[0]))
    else:
        sql = f"{base} ORDER BY {', '.join(nome for nome, _ in chaves)}"
    return sql, params


# --------------------------------------------------------------------------------------------------
# Pipelines (MongoDB)
# --------------------------------------------------------------------------------------------------
_MONGO_AMOSTRA = {
    "colecao": "fato_celulas",
    "ano": "tempo.ano",
    "turno": "tempo.turno",
    "uf": "local.uf",
    "regiao": "local.regiao",
    "faixa": "perfil.faixa",
    "exterior": {"local.exterior": False, "local.cod_tse": {"$ne": None}},
    "campos": {"ano": "$tempo.ano", "tipo": "$tempo.tipo", "uf": "$local.uf", "faixa_agrupada": "$perfil.faixa_agrupada"},
    "aptos": "$qt.aptos",
    "abstencao": "$qt.abstencao",
}
_MONGO_AGG = {
    "colecao": "agg_uf_eleicao_turno",
    "ano": "ano",
    "turno": "nr_turno",
    "uf": "sg_uf",
    "regiao": "nm_regiao",
    "faixa": None,
    "exterior": {"exterior": False},
    "campos": {"ano": "$ano", "tipo": "$tipo_eleicao", "uf": "$sg_uf", "faixa_agrupada": "$faixa_etaria_agrupada"},
    "aptos": "$qt_aptos",
    "abstencao": "$qt_abstencao",
}


def montar_pipeline(consulta: str, filtros) -> tuple[str, list[dict]]:
    """A coleção e o pipeline da consulta. O primeiro estágio é sempre o `$match` com os filtros."""
    plano = PLANOS[consulta]
    if usa_amostra(consulta, filtros):
        m = _MONGO_AMOSTRA
    else:
        m = {**_MONGO_AGG, "colecao": plano.agregada}
    ini, fim = _janela(consulta, filtros)
    cond: dict = {m["ano"]: {"$gte": ini, "$lte": fim}, m["turno"]: int(filtros.turno), **m["exterior"]}
    for campo, valores in ((m["uf"], filtros.ufs), (m["regiao"], filtros.regioes), (m["faixa"], filtros.faixas)):
        if valores and campo:
            cond[campo] = {"$in": list(valores)}
    nomes = [NOME_COLUNA[d] for d in plano.dimensoes]
    pipeline: list[dict] = [
        {"$match": cond},
        {
            "$group": {
                "_id": {n: m["campos"][d] for n, d in zip(nomes, plano.dimensoes)},
                "qt_aptos": {"$sum": m["aptos"]},
                "qt_abstencao": {"$sum": m["abstencao"]},
            }
        },
        {
            "$project": {
                "_id": 0,
                **{n: f"$_id.{n}" for n in nomes},
                "qt_aptos": 1,
                "qt_abstencao": 1,
                "taxa_abstencao": _razao("$qt_abstencao", "$qt_aptos"),
            }
        },
    ]
    if plano.com_anterior:
        ano_anterior = {"$subtract": ["$atual.ano", ANOS_ANTES]}
        mesma_eleicao = {"$filter": {"input": "$todos", "cond": {"$eq": ["$$this.ano", ano_anterior]}}}
        pipeline += [
            {"$group": {"_id": "$tipo_eleicao", "todos": {"$push": "$$ROOT"}}},
            {"$set": {"atual": "$todos"}},
            {"$unwind": "$atual"},
            {"$match": {"atual.ano": {"$gte": int(filtros.anos[0])}}},
            {
                "$project": {
                    "_id": 0,
                    "ano": "$atual.ano",
                    "tipo_eleicao": "$atual.tipo_eleicao",
                    "qt_aptos": "$atual.qt_aptos",
                    "qt_abstencao": "$atual.qt_abstencao",
                    "taxa_abstencao": "$atual.taxa_abstencao",
                    "taxa_anterior": {"$ifNull": [{"$arrayElemAt": [{"$map": {"input": mesma_eleicao, "in": "$$this.taxa_abstencao"}}, 0]}, None]},
                }
            },
            {
                "$project": {
                    "ano": 1,
                    "tipo_eleicao": 1,
                    "qt_aptos": 1,
                    "qt_abstencao": 1,
                    "taxa_abstencao": 1,
                    "variacao_pp": _variacao_pp("$taxa_abstencao", "$taxa_anterior"),
                }
            },
        ]
    if plano.com_posicao:
        pipeline += [
            {"$match": {"taxa_abstencao": {"$ne": None}}},
            {"$setWindowFields": {"partitionBy": "$ano", "sortBy": {"taxa_abstencao": -1}, "output": {"posicao": {"$rank": {}}}}},
            {"$project": {"_id": 0, **{c: 1 for c in COLUNAS[consulta]}}},
            {"$sort": {"ano": 1, "posicao": 1, "sg_uf": 1}},
        ]
    else:
        pipeline.append({"$sort": {n: 1 for n in nomes}})
    return m["colecao"], pipeline

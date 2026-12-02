"""Testes das fontes do painel Streamlit (`app/fontes.py` e `app/consultas_painel.py`).

Os testes sem marca rodam no host, sem rede: conferem o SQL e os pipelines que o painel monta.
Os testes marcados `nuvem` falam com o Supabase e o MongoDB Atlas (usuários de leitura do `.env`) e são
pulados quando o `.env` não existe.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import pytest

from app.consultas_painel import CHAVES, CONSULTAS, FAIXAS_POR_GRUPO, montar_pipeline, montar_sql, usa_amostra
from app.fontes import Filtros

RAIZ = Path(__file__).resolve().parent.parent
TEM_ENV = (RAIZ / ".env").exists()
pula_sem_env = pytest.mark.skipif(not TEM_ENV, reason="sem .env: as fontes na nuvem não estão configuradas")

FAIXAS_AMOSTRA = ["18 ANOS", "19 ANOS", "20 ANOS"]


def _achata(obj):
    """Todos os valores folha de uma estrutura de listas e dicionários (para achar o 'SP' no pipeline)."""
    if isinstance(obj, dict):
        for v in obj.values():
            yield from _achata(v)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            yield from _achata(v)
    else:
        yield obj


# --------------------------------------------------------------------------------------------------
# Sem rede
# --------------------------------------------------------------------------------------------------
@pytest.mark.parametrize("consulta", CONSULTAS)
def test_sql_filtros_parametrizados(consulta):
    """O valor do usuário vai nos parâmetros, nunca dentro do texto do SQL."""
    filtros = Filtros(ufs=["SP"], regioes=["Sudeste"], faixas=FAIXAS_AMOSTRA)
    for f in (Filtros(ufs=["SP"]), filtros):
        sql, params = montar_sql(consulta, f)
        assert "%s" in sql
        assert "'SP'" not in sql and "SP" not in sql.replace("%s", "")
        assert "Sudeste" not in sql and "ANOS" not in sql
        assert "SP" in list(_achata(params))
        # um placeholder para cada parâmetro
        assert sql.count("%s") == len(params)
    assert "2018" not in montar_sql(consulta, Filtros(anos=(2018, 2022)))[0]  # o ano também é parâmetro


@pytest.mark.parametrize("consulta", CONSULTAS)
def test_pipeline_match_primeiro(consulta):
    """O filtro entra no banco: o primeiro estágio do pipeline é o `$match`, com a UF dentro dele."""
    for f in (Filtros(anos=(2016, 2022), ufs=["SP"]), Filtros(anos=(2016, 2022), ufs=["SP"], regioes=["Sudeste"], faixas=FAIXAS_AMOSTRA, turno=2)):
        colecao, pipeline = montar_pipeline(consulta, f)
        assert colecao
        assert list(pipeline[0]) == ["$match"]
        assert "SP" in list(_achata(pipeline[0]))
        assert f.anos[1] in list(_achata(pipeline[0]))  # o ano também filtra no `$match`


def test_rota_agregada_ou_amostra():
    """Sem o filtro de faixa, o painel lê as agregadas completas; com ele, lê a amostra (ADR 0001)."""
    sem = Filtros(ufs=["SP"])
    com = Filtros(ufs=["SP"], faixas=FAIXAS_AMOSTRA)
    for consulta in ("indicadores", "serie", "mapa_uf", "ranking_uf"):
        assert not usa_amostra(consulta, sem) and usa_amostra(consulta, com)
        assert "agg_uf_eleicao_turno" in montar_sql(consulta, sem)[0]
        assert "fato_recorte" in montar_sql(consulta, com)[0]
        assert montar_pipeline(consulta, sem)[0] == "agg_uf_eleicao_turno"
        assert montar_pipeline(consulta, com)[0] == "fato_celulas"
    # a agregada de perfil não tem UF nem região: esses filtros também mandam a consulta para a amostra
    assert not usa_amostra("perfil", Filtros())
    assert usa_amostra("perfil", sem) and usa_amostra("perfil", Filtros(regioes=["Sul"])) and usa_amostra("perfil", com)
    assert "agg_perfil_eleicao" in montar_sql("perfil", Filtros())[0]
    assert montar_pipeline("perfil", Filtros())[0] == "agg_perfil_eleicao"


def test_turno_e_obrigatorio_e_a_taxa_e_razao_das_somas():
    """Um turno só em toda consulta, e a taxa sai de Σ abstenção / Σ aptos (nunca AVG de taxa)."""
    for consulta in CONSULTAS:
        sql, params = montar_sql(consulta, Filtros(turno=2))
        assert "nr_turno = %s" in sql and 2 in params
        assert "avg(" not in sql.lower()
        pipeline = montar_pipeline(consulta, Filtros(turno=2))[1]
        assert "$avg" not in json.dumps(pipeline, default=str)


def test_faixas_por_grupo_cobrem_os_rotulos_do_tse():
    rotulos = [r for lista in FAIXAS_POR_GRUPO.values() for r in lista]
    assert len(rotulos) == len(set(rotulos)) == 23
    assert set(FAIXAS_POR_GRUPO) == {"16–17", "18–24", "25–34", "35–44", "45–59", "60–69", "70+", "NÃO INFORMADO"}


# --------------------------------------------------------------------------------------------------
# Com a nuvem
# --------------------------------------------------------------------------------------------------
@pytest.fixture(scope="module")
def fontes():
    from dotenv import load_dotenv

    from app.fontes import FonteMongo, FonteSupabase

    load_dotenv(RAIZ / ".env")
    supa = FonteSupabase(os.environ["SUPABASE_DB_URL_LEITURA"])
    mongo = FonteMongo(os.environ["MONGODB_URI_LEITURA"], os.environ["MONGODB_DB"])
    yield supa, mongo
    supa.fechar()
    mongo.fechar()


COMBINACOES = {
    "periodo_completo_turno1": Filtros(anos=(2012, 2024), turno=1),
    "regioes_turno2": Filtros(anos=(2014, 2024), turno=2, regioes=["Sul", "Nordeste"]),
    "ufs_e_faixas_amostra": Filtros(anos=(2020, 2024), turno=1, ufs=["SP", "MG"], faixas=FAIXAS_AMOSTRA),
}


@pytest.mark.nuvem
@pula_sem_env
@pytest.mark.parametrize("nome", COMBINACOES)
@pytest.mark.parametrize("consulta", CONSULTAS)
def test_fontes_iguais(fontes, consulta, nome):
    """Para os mesmos filtros, o Supabase e o Mongo devolvem os mesmos números (PDF, item 1)."""
    from benchmarks.validar_consultas import comparar

    supa, mongo = fontes
    f = COMBINACOES[nome]
    a, b = supa.consultar(consulta, f), mongo.consultar(consulta, f)
    assert not a.df.empty, "a combinação precisa devolver linhas, senão o teste não prova nada"
    assert comparar(a.df, b.df, CHAVES[consulta]) == []
    assert a.fonte == "Supabase" and b.fonte == "MongoDB"
    assert a.tempo_ms > 0 and b.tempo_ms > 0
    assert a.amostra == b.amostra == usa_amostra(consulta, f)


@pytest.mark.nuvem
@pula_sem_env
@pytest.mark.parametrize("consulta", CONSULTAS)
def test_filtro_sem_dados(fontes, consulta):
    """DF não tem eleição municipal e o 2º turno geral de 2014 não existe em Brasília: df vazio, sem exceção."""
    for f in (Filtros(anos=(2024, 2024), turno=1, ufs=["DF"]), Filtros(anos=(2020, 2024), turno=1, ufs=["DF"])):
        for fonte in fontes:
            r = fonte.consultar(consulta, f)
            assert isinstance(r.df, pd.DataFrame)
            if f.anos == (2024, 2024):
                assert r.df.empty, f"{fonte.nome} devolveu linhas para DF em eleição municipal"
        # as duas fontes também concordam quando a combinação tem dados só em parte
        from benchmarks.validar_consultas import comparar

        assert comparar(fontes[0].consultar(consulta, f).df, fontes[1].consultar(consulta, f).df, CHAVES[consulta]) == []


@pytest.mark.nuvem
@pula_sem_env
def test_faixas_do_painel_existem_nas_duas_fontes(fontes):
    """Os rótulos que o painel oferece são os que existem na dimensão do Supabase e nos documentos do Mongo."""
    import psycopg

    supa, mongo = fontes
    with psycopg.connect(supa.url, autocommit=True) as c:
        no_sql = {r[0] for r in c.execute("select ds_faixa_etaria from dw.dim_faixa_etaria")}
    no_mongo = set(mongo.db["fato_celulas"].distinct("perfil.faixa"))
    oferecidos = {r for lista in FAIXAS_POR_GRUPO.values() for r in lista}
    assert oferecidos == no_sql
    assert no_mongo <= oferecidos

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
    """O DF não tem eleição municipal (só geral): df vazio e sem exceção nas duas fontes. Em 2020–2024 ele
    ainda tem a geral de 2022, então as duas fontes concordam em vez de vazias."""
    for f in (Filtros(anos=(2024, 2024), turno=1, ufs=["DF"]), Filtros(anos=(2020, 2024), turno=1, ufs=["DF"])):
        for fonte in fontes:
            r = fonte.consultar(consulta, f)
            assert isinstance(r.df, pd.DataFrame)
            if f.anos == (2024, 2024):
                assert r.df.empty, f"{fonte.nome} devolveu linhas para DF em eleição municipal"
        # as duas fontes também concordam quando a combinação tem dados só em parte
        from benchmarks.validar_consultas import comparar

        assert comparar(fontes[0].consultar(consulta, f).df, fontes[1].consultar(consulta, f).df, CHAVES[consulta]) == []


# UF e ano em que houve 1º turno mas não houve 2º turno (achados por consulta ao banco: nenhuma linha de turno 2
# nas agregadas nem na amostra).
SEM_SEGUNDO_TURNO = [(2012, "AL"), (2012, "TO"), (2016, "AC"), (2016, "RR")]


@pytest.mark.nuvem
@pula_sem_env
@pytest.mark.parametrize("ano,uf", SEM_SEGUNDO_TURNO)
@pytest.mark.parametrize("consulta", CONSULTAS)
def test_segundo_turno_que_nao_houve(fontes, consulta, ano, uf):
    """Sem 2º turno naquela UF e ano, o filtro de turno 2 dá df vazio nas duas fontes (agregadas e amostra)."""
    for faixas in ([], FAIXAS_AMOSTRA):  # as duas rotas: agregada completa e amostra
        f2 = Filtros(anos=(ano, ano), turno=2, ufs=[uf], faixas=faixas)
        for fonte in fontes:
            assert fonte.consultar(consulta, f2).df.empty, f"{fonte.nome}: {uf} em {ano} não teve 2º turno"
    # o mesmo filtro no 1º turno tem dados, então o vazio acima vem do turno e não de erro no filtro
    assert not fontes[0].consultar(consulta, Filtros(anos=(ano, ano), turno=1, ufs=[uf])).df.empty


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


# --------------------------------------------------------------------------------------------------
# Sem rede: nova tentativa de conexão e título da série
# --------------------------------------------------------------------------------------------------
class _ConexaoFalsa:
    """Imita a conexão do psycopg: cada `execute` consome um item de `roteiro` (exceção ou resultado)."""

    def __init__(self, roteiro, quebrada=False):
        self.roteiro, self.closed, self.broken, self.chamadas = list(roteiro), False, quebrada, 0

    def execute(self, sql, params):
        self.chamadas += 1
        item = self.roteiro.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    def close(self):
        self.closed = True


class _CursorFalso:
    def __init__(self, colunas, linhas):
        self.description = [type("C", (), {"name": c})() for c in colunas]
        self._linhas = linhas

    def fetchall(self):
        return self._linhas


def _fonte_falsa(monkeypatch, conexoes):
    from app.fontes import FonteSupabase

    fonte = FonteSupabase("postgresql://usuario@servidor/banco")  # URL de mentira: nada se conecta
    abertas = iter(conexoes)

    def _abrir():
        if fonte._conn is None or fonte._conn.closed:
            fonte._conn = next(abertas)
        return fonte._conn

    monkeypatch.setattr(fonte, "_conexao", _abrir)
    return fonte


def test_timeout_da_consulta_nao_e_repetido(monkeypatch):
    """QueryCanceled (statement_timeout de 60 s) sobe na hora: a consulta roda uma vez só."""
    import psycopg

    conn = _ConexaoFalsa([psycopg.errors.QueryCanceled("canceling statement due to statement timeout")])
    fonte = _fonte_falsa(monkeypatch, [conn])
    with pytest.raises(psycopg.errors.QueryCanceled):
        fonte.consultar("serie", Filtros())
    assert conn.chamadas == 1


def test_erro_de_servidor_com_conexao_viva_nao_e_repetido(monkeypatch):
    import psycopg

    conn = _ConexaoFalsa([psycopg.OperationalError("erro qualquer do servidor")])
    fonte = _fonte_falsa(monkeypatch, [conn])
    with pytest.raises(psycopg.OperationalError):
        fonte.consultar("serie", Filtros())
    assert conn.chamadas == 1


def test_conexao_quebrada_abre_outra_e_tenta_uma_vez_mais(monkeypatch):
    import psycopg

    from app.consultas_painel import COLUNAS

    cursor = _CursorFalso(COLUNAS["serie"], [(2024, "municipal", 100, 20, 0.2)])
    queda = _ConexaoFalsa([psycopg.OperationalError("server closed the connection unexpectedly")], quebrada=True)
    nova = _ConexaoFalsa([cursor])
    fonte = _fonte_falsa(monkeypatch, [queda, nova])
    r = fonte.consultar("serie", Filtros())
    assert queda.chamadas == 1 and queda.closed and nova.chamadas == 1
    assert len(r.df) == 1 and r.fonte == "Supabase"


def test_titulo_da_serie_compara_so_o_mesmo_tipo():
    from app.graficos_painel import titulo_serie

    df = pd.DataFrame({
        "ano": [2012, 2014, 2022, 2024],
        "tipo_eleicao": ["municipal", "geral", "geral", "municipal"],
        "taxa_abstencao": [0.164, 0.193, 0.208, 0.217],
    })
    t = titulo_serie(df, 1)
    assert "nas municipais subiu de 16,4% (2012) para 21,7% (2024)" in t
    assert "nas gerais subiu de 19,3% (2014) para 20,8% (2022)" in t
    # um período que começa numa geral e termina numa municipal não pode virar "subiu de 19,3% (2014) para 21,7% (2024)"
    so_dois = df[df["ano"].isin([2014, 2024])]
    t2 = titulo_serie(so_dois, 1)
    assert "(2014) para 21,7% (2024)" not in t2
    assert "nas gerais de 2014 foi de 19,3%" in t2 and "nas municipais de 2024 foi de 21,7%" in t2


def test_mapa_na_amostra_diz_que_a_contagem_nao_e_o_total():
    from app.graficos_painel import fig_mapa

    d = pd.DataFrame({"ano": [2024, 2024], "sg_uf": ["SP", "MG"], "qt_aptos": [3000, 2000],
                      "qt_abstencao": [600, 400], "taxa_abstencao": [0.2, 0.2]})
    assert "não é o total" in fig_mapa(d, 2024, 1, True).data[0].hovertemplate
    assert "não é o total" not in fig_mapa(d, 2024, 1, False).data[0].hovertemplate


def test_legenda_so_formata_o_numero():
    from app.graficos_painel import texto_legenda

    t = texto_legenda("MongoDB", 1234.4, False, True)
    assert t == "MongoDB · 1.234 ms · amostra de 1%: taxas estimadas, contagens só da amostra"
    assert texto_legenda("Supabase", 21.2, True, False) == "Supabase · 21 ms · do cache (tempo da consulta original)"


def test_rodape_da_amostra_cabe_no_mapa_de_meia_largura():
    from app.graficos_painel import rodape_fonte

    assert len("Fonte: " + rodape_fonte(True) + ". 1º turno de 2024.") <= 95  # o mapa tem cerca de 700 px a 11 px


def test_titulo_do_perfil_com_uma_faixa_so_diz_a_taxa():
    from app.graficos_painel import titulo_perfil

    uma = pd.DataFrame({"ano": [2022, 2024], "faixa_etaria_agrupada": ["18–24", "18–24"], "taxa_abstencao": [0.2, 0.241]})
    assert titulo_perfil(uma) == "Em 2024, a abstenção entre 18–24 anos é de 24,1%"
    duas = pd.DataFrame({"ano": [2024, 2024], "faixa_etaria_agrupada": ["18–24", "70+"], "taxa_abstencao": [0.241, 0.511]})
    assert titulo_perfil(duas) == "Em 2024, a abstenção é maior entre 70+ anos (51,1%) e menor entre 18–24 (24,1%)"

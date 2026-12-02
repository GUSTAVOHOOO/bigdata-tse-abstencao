"""Testes do modelo de documentos do MongoDB (sem rede e sem servidor).

Os três primeiros são os da Task 7; os demais guardam as regras que os pipelines precisam manter.
"""
from __future__ import annotations

import datetime
import json

import pandas as pd

from mongodb.documentos import documentos_municipios, fato_para_documentos
from mongodb.pipelines import PIPELINES


def _dims() -> dict[str, pd.DataFrame]:
    return {
        "dim_tempo": pd.DataFrame(
            {
                "sk_tempo": [0, 1],
                "ano": [None, 2022.0],
                "nr_turno": [None, 1.0],
                "data_turno": [None, "2022-10-02"],
                "mes_ano": ["NÃO INFORMADO", "2022-10"],
                "tipo_eleicao": ["NÃO INFORMADO", "geral"],
            }
        ),
        "dim_local": pd.DataFrame(
            {
                "sk_local": [0, 1, 2],
                "cd_municipio_tse": [None, "71072", "29173"],
                "cd_municipio_ibge": [None, "3550308", None],
                "nm_municipio": ["NÃO INFORMADO", "SÃO PAULO", "KATMANDU"],
                "sg_uf": ["NÃO INFORMADO", "SP", "ZZ"],
                "nm_regiao": ["NÃO INFORMADO", "Sudeste", "Exterior"],
                "exterior": [False, False, True],
            }
        ),
        "dim_faixa_etaria": pd.DataFrame(
            {
                "sk_faixa_etaria": [0, 1],
                "cd_faixa_etaria": [None, 4044.0],
                "ds_faixa_etaria": ["NÃO INFORMADO", "40 a 44 anos"],
                "faixa_etaria_agrupada": ["NÃO INFORMADO", "35–44"],
                "grupo_idade": ["NÃO INFORMADO", "18–69"],
            }
        ),
        "dim_escolaridade": pd.DataFrame(
            {
                "sk_escolaridade": [0, 6],
                "cd_grau_escolaridade": [None, 6.0],
                "ds_grau_escolaridade": ["NÃO INFORMADO", "ENSINO MÉDIO COMPLETO"],
            }
        ),
        "dim_perfil_demografico": pd.DataFrame(
            {
                "sk_perfil": [0, 7],
                "cd_genero": [None, 4.0],
                "ds_genero": ["NÃO INFORMADO", "FEMININO"],
                "cd_estado_civil": [None, 3.0],
                "ds_estado_civil": ["NÃO INFORMADO", "CASADO"],
            }
        ),
    }


def _fato() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "sk_tempo": [1, 1],
            "sk_local": [1, 2],
            "sk_faixa_etaria": [1, 0],
            "sk_escolaridade": [6, 0],
            "sk_perfil": [7, 0],
            "nr_zona": [1, 5],
            "qt_aptos": [120, 30],
            "qt_comparecimento": [100, 20],
            "qt_abstencao": [20, 10],
            "qt_comparec_facultativo": [0, 3],
            "qt_abst_facultativo": [0, 1],
            "voto_facultativo": [False, None],
            "tem_2o_turno": [True, False],
            "inconsistente": [False, False],
            "perfil_implausivel": [False, False],
            "ano": [2022, 2022],
        }
    )


def test_documento_embute_dimensoes():
    docs = list(fato_para_documentos(_fato(), _dims()))
    assert len(docs) == 2
    d = docs[0]
    assert "_id" not in d
    assert d["local"]["uf"] == "SP" and d["local"]["cod_ibge"] == "3550308"
    assert d["tempo"]["ano"] == 2022 and d["tempo"]["turno"] == 1 and d["tempo"]["tipo"] == "geral"
    assert d["qt"]["aptos"] == 120 and d["qt"]["abstencao"] == 20
    assert d["perfil"]["faixa"] == "40 a 44 anos" and d["perfil"]["facultativo"] is False
    assert d["flags"]["tem_2o_turno"] is True
    # tipos nativos: int de verdade, bool de verdade, data como datetime (BSON date)
    assert type(d["qt"]["aptos"]) is int and type(d["tempo"]["ano"]) is int
    assert type(d["local"]["exterior"]) is bool and type(d["flags"]["inconsistente"]) is bool
    assert type(d["tempo"]["data"]) is datetime.datetime and d["tempo"]["data"] == datetime.datetime(2022, 10, 2)
    # o exterior não tem código IBGE e o ausente vira None (campo presente, valor nulo) em todo lugar
    e = docs[1]
    assert e["local"]["cod_ibge"] is None and e["local"]["exterior"] is True
    assert e["perfil"]["facultativo"] is None
    assert set(d) == {"tempo", "local", "perfil", "qt", "flags"}
    assert set(d["tempo"]) == {"ano", "turno", "tipo", "data"}
    assert set(d["local"]) == {"cod_tse", "cod_ibge", "municipio", "uf", "regiao", "exterior", "zona"}
    assert set(d["perfil"]) == {
        "faixa", "faixa_agrupada", "grupo_idade", "escolaridade", "genero", "estado_civil", "facultativo",
    }
    assert set(d["qt"]) == {"aptos", "comparecimento", "abstencao", "comparec_facultativo", "abst_facultativo"}
    assert set(d["flags"]) == {"tem_2o_turno", "inconsistente", "perfil_implausivel"}


def test_municipios_referenciam_ibge_e_pulam_o_exterior():
    ibge = pd.DataFrame(
        {
            "sk_local": [1, 1],
            "ano": [2020, 2022],
            "populacao": [12_000_000.0, None],
            "fonte_populacao": ["censo", "censo"],
            "pib_mil_reais": [1000.0, 2000.0],
            "ano_pib": [2020.0, 2021.0],
            "pib_per_capita": [83.3, 90.0],
        }
    )
    docs = list(documentos_municipios(_dims()["dim_local"], ibge))
    assert [d["_id"] for d in docs] == ["3550308"]  # exterior e "não informado" ficam de fora
    d = docs[0]
    assert d["uf"] == "SP" and d["cod_tse"] == "71072"
    assert [x["ano"] for x in d["ibge"]] == [2020, 2022]
    assert type(d["ibge"][0]["populacao"]) is int and d["ibge"][1]["populacao"] is None
    assert type(d["ibge"][0]["pib_mil_reais"]) is int


def test_pipeline_c1_razao_de_somas():
    pipe = PIPELINES["C1"]({})
    grupo = next(e["$group"] for e in pipe if "$group" in e)
    soma_aptos = grupo["qt_aptos"]
    soma_abst = grupo["qt_abstencao"]
    assert soma_aptos == {"$sum": "$qt.aptos"} and soma_abst == {"$sum": "$qt.abstencao"}
    projeto = next(e["$project"] for e in pipe if "$project" in e)
    texto = json.dumps(projeto)
    assert "$divide" in texto and "$qt_abstencao" in texto and "$qt_aptos" in texto
    # nada de média de taxa em nenhum pipeline, e nenhum soma turnos: o turno está sempre no `_id` do primeiro $group
    for nome, fabrica in PIPELINES.items():
        assert "$avg" not in json.dumps(fabrica({})), nome


def test_filtros_viram_match():
    pipe = PIPELINES["C1"]({"anos": [2022], "ufs": ["SP"]})
    assert "$match" in pipe[0]
    m = pipe[0]["$match"]
    assert m["tempo.ano"] == {"$in": [2022]}
    assert m["local.uf"] == {"$in": ["SP"]}
    # a regra do exterior (a mesma do warehouse/consultas.sql) entra no mesmo $match
    assert m["local.exterior"] is False
    for nome, fabrica in PIPELINES.items():
        assert "$match" in fabrica({"anos": [2022], "turno": 1})[0], nome


def test_turno_e_faixas_no_match():
    m = PIPELINES["C5"]({"turno": 2, "faixas": ["40 a 44 anos"]})[0]["$match"]
    assert m["tempo.turno"] == 2
    assert m["perfil.faixa"] == {"$in": ["40 a 44 anos"]}


def test_c7_usa_lookup_em_municipios():
    pipe = PIPELINES["C7"]({"anos": [2022]})
    assert "$match" in pipe[0]
    assert any("$lookup" in e and e["$lookup"]["from"] == "municipios" for e in pipe)
    assert "$setWindowFields" in json.dumps(pipe)  # os quintis saem de uma janela, dentro do $facet


def test_codigo_de_escolaridade_bate_com_a_dimensao():
    """A C4 devolve o código do grau a partir do rótulo; confere contra a dim_escolaridade exportada."""
    import pytest

    from mongodb.pipelines import CODIGO_ESCOLARIDADE

    arquivo = pd.io.common.stringify_path("data/gold/servico/dim_escolaridade.parquet")
    try:
        dim = pd.read_parquet(arquivo)
    except (FileNotFoundError, OSError):
        pytest.skip("Parquet da Gold não está no disco")
    esperado = {r.ds_grau_escolaridade: int(r.cd_grau_escolaridade) for r in dim.dropna(subset=["cd_grau_escolaridade"]).itertuples()}
    assert CODIGO_ESCOLARIDADE == esperado

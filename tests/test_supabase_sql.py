"""Testes textuais do SQL da camada de serviço no Supabase (sem rede, sem banco).

Analisam `supabase/schema.sql`, `supabase/indices.sql` e `supabase/consultas.sql`. A carga e as
consultas de verdade rodam contra o banco na nuvem e ficam fora da suíte do host.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parent.parent
SUPABASE = RAIZ / "supabase"
DIMENSOES = [
    "dim_tempo",
    "dim_local",
    "dim_faixa_etaria",
    "dim_escolaridade",
    "dim_perfil_demografico",
]
AGREGADAS = ["agg_uf_eleicao_turno", "agg_municipio_eleicao_turno", "agg_perfil_eleicao"]
FKS = ["sk_tempo", "sk_local", "sk_faixa_etaria", "sk_escolaridade", "sk_perfil"]


def _sem_comentarios(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql)


def _tabelas(sql: str) -> dict[str, str]:
    """`{"dim_tempo": corpo entre parênteses, ...}` para cada `create table dw.<nome> (...)`."""
    texto = _sem_comentarios(sql)
    tabelas = {}
    for m in re.finditer(r"create\s+table\s+(?:if\s+not\s+exists\s+)?dw\.(\w+)\s*\((.*?)\)\s*;", texto, re.S | re.I):
        tabelas[m.group(1)] = m.group(2)
    return tabelas


@pytest.fixture(scope="module")
def schema() -> dict[str, str]:
    return _tabelas((SUPABASE / "schema.sql").read_text(encoding="utf-8"))


def test_schema_sql_tem_pk_fk(schema):
    esperadas = DIMENSOES + ["ibge_municipio_ano", "fato_recorte"] + AGREGADAS
    assert sorted(schema) == sorted(esperadas)
    for nome in DIMENSOES + ["ibge_municipio_ano"] + AGREGADAS:
        assert re.search(r"primary\s+key", schema[nome], re.I), f"{nome} sem primary key"
    for nome in DIMENSOES:  # a chave substituta é a primária
        assert re.search(rf"\b{FKS[DIMENSOES.index(nome)]}\b\s+integer\s+primary\s+key", schema[nome], re.I), nome
    fato = schema["fato_recorte"]
    assert len(re.findall(r"\breferences\b", fato, re.I)) == 5
    for fk, dim in zip(FKS, DIMENSOES):
        assert re.search(rf"{fk}\s+integer\s+not\s+null\s+references\s+dw\.{dim}\s*\(\s*{fk}\s*\)", fato, re.I), fk
    # Tipos pedidos e a coluna de partição `ano`, que a fato do recorte mantém
    texto = " ".join(schema.values()).lower()
    for tipo in ("smallint", "integer", "bigint", "numeric", "date", "boolean", "text"):
        assert re.search(rf"\b{tipo}\b", texto), f"nenhuma coluna {tipo}"
    assert re.search(r"\bano\s+smallint\b", fato, re.I)


def test_schema_somas_das_agregadas_em_bigint(schema):
    for nome in AGREGADAS:
        for coluna in ("qt_aptos", "qt_comparecimento", "qt_abstencao"):
            assert re.search(rf"\b{coluna}\s+bigint\b", schema[nome], re.I), f"{nome}.{coluna} deve ser bigint"
    assert re.search(r"\bpib_mil_reais\s+bigint\b", schema["ibge_municipio_ano"], re.I)


def test_indices_cobrem_fks_ano_e_uf():
    sql = _sem_comentarios((SUPABASE / "indices.sql").read_text(encoding="utf-8")).lower()
    for fk in FKS:
        assert re.search(rf"on\s+dw\.fato_recorte\s*\(\s*{fk}\s*\)", sql), f"sem índice em {fk}"
    assert re.search(r"on\s+dw\.fato_recorte\s*\(\s*sk_tempo\s*,\s*sk_local\s*\)", sql)
    assert re.search(r"on\s+dw\.fato_recorte\s*\(\s*ano\s*\)", sql)


def test_agregadas_filtram_ano_turno_uf_pela_chave_primaria(schema):
    """Sem índice extra: a chave primária das agregadas começa em (ano, nr_turno, sg_uf)."""
    for nome in ("agg_uf_eleicao_turno", "agg_municipio_eleicao_turno"):
        assert re.search(r"primary\s+key\s*\(\s*ano\s*,\s*nr_turno\s*,\s*sg_uf\b", schema[nome], re.I), nome
    assert re.search(r"primary\s+key\s*\(\s*ano\s*,\s*nr_turno\b", schema["agg_perfil_eleicao"], re.I)


def test_consultas_dez_blocos_sobre_o_recorte():
    texto = (SUPABASE / "consultas.sql").read_text(encoding="utf-8")
    marcas = re.findall(r"^--\s*(C\d+)\b", texto, re.M)
    assert marcas == [f"C{i}" for i in range(1, 11)]
    assert "dw.fato_comparecimento" not in texto
    assert texto.count("dw.fato_recorte") >= 10
    assert "l.exterior = FALSE" in texto and "l.sk_local <> 0" in texto
    assert "NTILE(5)" in texto and "RANK()" in texto and "LAG(" in texto


def test_carga_apaga_tabela_a_tabela():
    """O `etl_carga` não pode dar `drop schema dw cascade`: a carga apaga cada tabela."""
    codigo = (SUPABASE / "carga.py").read_text(encoding="utf-8").lower()
    assert "drop table if exists" in codigo and "cascade" in codigo
    assert "drop schema" not in codigo

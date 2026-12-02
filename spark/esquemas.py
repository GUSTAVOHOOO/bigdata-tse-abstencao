"""Esquemas explícitos da camada Bronze para leitura sem inferência em PySpark."""
from __future__ import annotations

from pyspark.sql.types import StringType, StructField, StructType

# União das 43 colunas dos CSVs de comparecimento e abstenção do TSE (2012–2024),
# exatamente na ordem publicada nos arquivos oficiais.
COLUNAS_BRONZE_TSE: tuple[str, ...] = (
    "DT_GERACAO",
    "HH_GERACAO",
    "ANO_ELEICAO",
    "NR_TURNO",
    "SG_UF",
    "CD_MUNICIPIO",
    "NM_MUNICIPIO",
    "NR_ZONA",
    "CD_GENERO",
    "DS_GENERO",
    "CD_ESTADO_CIVIL",
    "DS_ESTADO_CIVIL",
    "CD_FAIXA_ETARIA",
    "DS_FAIXA_ETARIA",
    "CD_GRAU_ESCOLARIDADE",
    "DS_GRAU_ESCOLARIDADE",
    "CD_COR_RACA",
    "DS_COR_RACA",
    "CD_QUILOMBOLA",
    "DS_QUILOMBOLA",
    "CD_INTERPRETE_LIBRAS",
    "DS_INTERPRETE_LIBRAS",
    "CD_IDENTIDADE_GENERO",
    "DS_IDENTIDADE_GENERO",
    "CD_IDIOMA_INDIGENA",
    "DS_IDIOMA_INDIGENA",
    "CD_GRUPO_INDIGENA",
    "DS_GRUPO_INDIGENA",
    "QT_APTOS",
    "QT_COMPARECIMENTO",
    "QT_ABSTENCAO",
    "QT_COMPARECIMENTO_DEFICIENCIA",
    "QT_ABSTENCAO_DEFICIENCIA",
    "QT_COMPARECIMENTO_TTE",
    "QT_ABSTENCAO_TTE",
    "QT_COMPAREC_FACULTATIVO",
    "QT_ABST_FACULTATIVO",
    "QT_COMPAREC_OBRIGATORIO",
    "QT_ABST_OBRIGATORIO",
    "QT_COMPAREC_DEFIC_FACULTATIVO",
    "QT_ABST_DEFIC_FACULTATIVO",
    "QT_COMPAREC_DEFIC_OBRIGATORIO",
    "QT_ABST_DEFIC_OBRIGATORIO",
)

SCHEMA_BRONZE_TSE: StructType = StructType(
    [StructField(nome, StringType(), True) for nome in COLUNAS_BRONZE_TSE]
)

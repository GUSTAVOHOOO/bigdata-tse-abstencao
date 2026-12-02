"""Testes do parser mínimo da fonte complementar perfil_eleitorado (plano B)."""
import io
import zipfile
from pathlib import Path
from unittest.mock import patch

from src import eleitorado

FIXTURE = Path(__file__).parent / "fixtures" / "amostra_eleitorado.csv"


def test_ler_eleitorado_separador_e_encoding():
    df = eleitorado.ler_eleitorado(FIXTURE)

    assert len(df) == 5
    assert "SG_UF" in df.columns
    assert "QT_ELEITORES" in df.columns
    assert set(df["SG_UF"]) == {"AC"}
    assert "ENSINO MÉDIO COMPLETO" in set(df["DS_GRAU_ESCOLARIDADE"])
    assert "Cisgênero" in set(df["DS_IDENTIDADE_GENERO"])
    assert int(df["QT_ELEITORES"].sum()) == 589 + 1 + 192 + 38 + 8


def test_contar_linhas_eleitorado():
    assert eleitorado.contar_linhas(FIXTURE) == 5


def test_extrair_eleitorado_deriva_uf_ausente_pelo_cabecalho(tmp_path):
    cab = '"DT_GERACAO";"HH_GERACAO";"AA_ELEICAO";"SG_UF";"CD_MUNICIPIO";"QT_ELEITORES"\r\n'
    linha = lambda uf, q: f'"12/09/2025";"10:00:00";2024;"{uf}";"00001";{q}\r\n'
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("perfil_eleitorado_2024_AC.csv", (cab + linha("AC", 10)).encode("latin-1"))
        z.writestr(
            "perfil_eleitorado_2024_BRASIL.csv",
            (cab + linha("AC", 10) + linha("DF", 20) + linha("ZZ", 30)).encode("latin-1"),
        )
    zp = tmp_path / "perfil_eleitorado_2024.zip"
    zp.write_bytes(buf.getvalue())
    pasta = tmp_path / "2024"

    arquivos = eleitorado.extrair_eleitorado(zp, pasta)

    assert [a.name for a in arquivos] == [
        "perfil_eleitorado_2024_AC.csv",
        "perfil_eleitorado_2024_DF.csv",
        "perfil_eleitorado_2024_ZZ.csv",
    ]
    assert not (pasta / "perfil_eleitorado_2024_BRASIL.csv").exists()
    assert eleitorado.contar_linhas(pasta / "perfil_eleitorado_2024_DF.csv") == 1


def test_baixar_eleitorado_reusa_helper_coleta(tmp_path):
    with patch("src.eleitorado.baixar", return_value=tmp_path / "perfil_eleitorado_2024.zip") as mock_baixar:
        caminho = eleitorado.baixar_eleitorado(2024, pasta_base=tmp_path)

    mock_baixar.assert_called_once_with(
        "https://cdn.tse.jus.br/estatistica/sead/odsele/perfil_eleitorado/perfil_eleitorado_2024.zip",
        tmp_path / "perfil_eleitorado_2024.zip",
    )
    assert caminho == tmp_path / "perfil_eleitorado_2024.zip"

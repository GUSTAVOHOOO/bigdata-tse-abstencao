"""Testes da ingestão na Bronze (HDFS) — funções puras, sem depender do cluster."""
from datetime import datetime
from pathlib import Path

from hdfs import ingestao

FIXTURE_2014 = Path(__file__).parent / "fixtures" / "amostra_tse_2014.csv"


def test_planejar_ingestao_destino(tmp_path):
    pasta = tmp_path / "2014"
    pasta.mkdir()
    nome = "perfil_comparecimento_abstencao_2014_AC.csv"
    csv_local = pasta / nome
    csv_local.write_text("A;B\n1;2\n", encoding="latin-1")

    itens = ingestao.planejar_ingestao(pasta, 2014)

    assert len(itens) == 1
    assert itens[0].origem == csv_local
    assert itens[0].destino_hdfs == f"/datalake/bronze/tse/ano=2014/{nome}"
    assert itens[0].arquivo_origem == nome


def test_planejar_ingestao_ignora_nao_csv_e_ordena(tmp_path):
    pasta = tmp_path / "2024"
    pasta.mkdir()
    (pasta / "perfil_comparecimento_abstencao_2024_SP.csv").write_text("A\n1\n", encoding="latin-1")
    (pasta / "perfil_comparecimento_abstencao_2024_AC.csv").write_text("A\n1\n", encoding="latin-1")
    (pasta / "leiame.pdf").write_bytes(b"%PDF-1.4")
    (pasta / ".derivados_brasil_ok").write_text("ok", encoding="utf-8")

    itens = ingestao.planejar_ingestao(pasta, 2024)

    assert [i.arquivo_origem for i in itens] == [
        "perfil_comparecimento_abstencao_2024_AC.csv",
        "perfil_comparecimento_abstencao_2024_SP.csv",
    ]


def test_planejar_ingestao_destino_base_eleitorado(tmp_path):
    pasta = tmp_path / "2024"
    pasta.mkdir()
    nome = "perfil_eleitorado_2024.csv"
    (pasta / nome).write_text("A;B\n1;2\n", encoding="latin-1")

    itens = ingestao.planejar_ingestao(
        pasta, 2024, destino_base="/datalake/bronze/tse_eleitorado"
    )

    assert len(itens) == 1
    assert itens[0].destino_hdfs == f"/datalake/bronze/tse_eleitorado/ano=2024/{nome}"


def test_manifesto_campos():
    item = ingestao.ItemIngestao(
        origem=FIXTURE_2014,
        destino_hdfs=f"/datalake/bronze/tse/ano=2014/{FIXTURE_2014.name}",
        arquivo_origem=FIXTURE_2014.name,
    )
    url = "https://cdn.tse.jus.br/estatistica/sead/odsele/perfil_comparecimento_abstencao/perfil_comparecimento_abstencao_2014.zip"

    manifesto = ingestao.gerar_manifesto([item], url=url)

    assert len(manifesto) == 1
    reg = manifesto[0]
    assert set(reg.keys()) == {"arquivo_origem", "url", "data_ingestao", "bytes", "linhas"}
    assert reg["arquivo_origem"] == FIXTURE_2014.name
    assert reg["url"] == url
    assert reg["bytes"] == FIXTURE_2014.stat().st_size
    assert reg["linhas"] == 200
    # data_ingestao deve ser ISO-8601 válido
    dt = datetime.fromisoformat(reg["data_ingestao"])
    assert dt.year >= 2020


def test_planejar_ingestao_ibge(tmp_path):
    (tmp_path / "populacao_municipios.parquet").write_bytes(b"PAR1")
    (tmp_path / "pib_municipios.parquet").write_bytes(b"PAR1")
    (tmp_path / "notas.txt").write_text("ignorar", encoding="utf-8")

    itens = ingestao.planejar_ingestao_ibge(tmp_path)

    assert [i.destino_hdfs for i in itens] == [
        "/datalake/bronze/ibge/pib_municipios.parquet",
        "/datalake/bronze/ibge/populacao_municipios.parquet",
    ]


def test_montar_volume_bronze_soma_tse_e_geral():
    registros = [
        {"fonte": "tse_comparecimento", "ano": "2024", "arquivos": 26, "linhas": 48_728_368, "bytes": 1000},
        {"fonte": "tse_eleitorado", "ano": "2024", "arquivos": 1, "linhas": 4_500_000, "bytes": 500},
        {"fonte": "ibge", "ano": "2012-2024", "arquivos": 4, "linhas": 89_000, "bytes": 100},
    ]
    df = ingestao.montar_volume_bronze(registros)
    assert list(df.columns) == ["fonte", "ano", "arquivos", "linhas", "bytes"]
    total_tse = df[df["fonte"] == "total_tse"].iloc[0]
    total_geral = df[df["fonte"] == "total_geral"].iloc[0]
    assert total_tse["linhas"] == 53_228_368
    assert total_tse["arquivos"] == 27
    assert total_geral["linhas"] == 53_317_368
    assert total_geral["bytes"] == 1600


def test_ingerir_fonte_idempotente_e_mantem_csvs_locais(tmp_path, monkeypatch):
    pasta_ano = tmp_path / "2014"
    pasta_ano.mkdir()
    csv_local = pasta_ano / "perfil_comparecimento_abstencao_2014_AC.csv"
    csv_local.write_text("A;B\n1;2\n3;4\n", encoding="latin-1")

    comandos = []
    monkeypatch.setattr(ingestao, "_hdfs", lambda *args: comandos.append(args))

    resumo = ingestao.ingerir_fonte(
        anos=[2014],
        pasta_base=tmp_path,
        destino_base="/datalake/bronze/tse",
        url_template="https://exemplo/{ano}.zip",
        fonte="tse_comparecimento",
    )

    assert comandos[0] == ("dfs", "-rm", "-r", "-f", "/datalake/bronze/tse/ano=2014")
    assert comandos[1] == ("dfs", "-mkdir", "-p", "/datalake/bronze/tse/ano=2014")
    assert comandos[2][:3] == ("dfs", "-put", "-f")
    assert comandos[2][-1] == "/datalake/bronze/tse/ano=2014/"
    assert csv_local.exists()  # CSV local preservado para benchmarks
    assert resumo == [
        {
            "fonte": "tse_comparecimento",
            "ano": "2014",
            "arquivos": 1,
            "linhas": 2,
            "bytes": csv_local.stat().st_size,
        }
    ]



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


def _manifestos_bronze_completos() -> list[dict]:
    """Manifestos representativos dos 7 anos TSE + eleitorado 2024 + IBGE."""
    comp = [
        ("2012", 26, 4_343_342, 1_223_444_970),
        ("2014", 28, 8_106_360, 2_284_303_996),
        ("2016", 26, 4_644_846, 1_310_067_381),
        ("2018", 28, 8_377_682, 2_361_793_031),
        ("2020", 26, 4_644_923, 1_311_060_201),
        ("2022", 28, 8_785_738, 2_477_742_034),
        ("2024", 26, 9_825_477, 2_564_910_477),
    ]
    manifestos = []
    for ano, n_arq, linhas, n_bytes in comp:
        arquivos = [
            {
                "arquivo_origem": f"uf_{i}.csv",
                "url": f"https://exemplo/{ano}.zip",
                "data_ingestao": "2026-12-02T00:00:00+00:00",
                "bytes": n_bytes if i == 0 else 0,
                "linhas": linhas if i == 0 else 0,
            }
            for i in range(n_arq)
        ]
        manifestos.append({"fonte": "tse_comparecimento", "ano": ano, "arquivos": arquivos})

    manifestos.append(
        {
            "fonte": "tse_eleitorado",
            "ano": "2024",
            "arquivos": [
                {
                    "arquivo_origem": f"el_{i}.csv",
                    "url": "https://exemplo/perfil_eleitorado_2024.zip",
                    "data_ingestao": "2026-12-02T00:00:00+00:00",
                    "bytes": 1_791_485_048 if i == 0 else 0,
                    "linhas": 8_940_315 if i == 0 else 0,
                }
                for i in range(26)
            ],
        }
    )
    manifestos.append(
        {
            "fonte": "ibge",
            "ano": "2012-2024",
            "arquivos": [
                {
                    "arquivo_origem": f"ibge_{i}.parquet",
                    "url": "ibge",
                    "data_ingestao": "2026-12-02T00:00:00+00:00",
                    "bytes": 1_183_789 if i == 0 else 0,
                    "linhas": 94_698 if i == 0 else 0,
                }
                for i in range(4)
            ],
        }
    )
    return manifestos


def test_volume_bronze_dos_manifestos_completo():
    manifestos = _manifestos_bronze_completos()

    df = ingestao.volume_bronze_dos_manifestos(manifestos)

    assert list(df.columns) == ["fonte", "ano", "arquivos", "linhas", "bytes"]
    assert len(df) == 11  # 7 anos comparecimento + eleitorado 2024 + ibge + 2 totais
    total_tse = df[df["fonte"] == "total_tse"].iloc[0]
    total_geral = df[df["fonte"] == "total_geral"].iloc[0]
    assert int(total_tse["arquivos"]) == 214
    assert int(total_tse["linhas"]) == 57_668_683
    assert int(total_geral["arquivos"]) == 218
    assert int(total_geral["linhas"]) == 57_763_381


def test_volume_bronze_dos_manifestos_reingestao_um_ano_mantem_demais():
    manifestos = _manifestos_bronze_completos()
    # Simula reingestão de 2014: apenas o manifesto de 2014 muda
    atualizados = [
        {
            "fonte": "tse_comparecimento",
            "ano": "2014",
            "arquivos": [
                {
                    "arquivo_origem": "perfil_2014_AC.csv",
                    "url": "https://exemplo/2014.zip",
                    "data_ingestao": "2026-12-02T01:00:00+00:00",
                    "bytes": 1234,
                    "linhas": 8_106_360,
                }
            ],
        }
        if (m["fonte"] == "tse_comparecimento" and m["ano"] == "2014")
        else m
        for m in manifestos
    ]

    df = ingestao.volume_bronze_dos_manifestos(atualizados)

    anos_comp = list(df[df["fonte"] == "tse_comparecimento"]["ano"])
    assert anos_comp == ["2012", "2014", "2016", "2018", "2020", "2022", "2024"]
    assert len(df[df["fonte"] == "tse_eleitorado"]) == 1
    assert len(df[df["fonte"] == "ibge"]) == 1
    assert int(df[df["fonte"] == "total_tse"].iloc[0]["linhas"]) == 57_668_683


def test_decidir_anos_eleitorado_automatico_e_override():
    # Abaixo de 50M sem eleitorado na Bronze -> aciona plano B padrão ([2024])
    assert ingestao.decidir_anos_eleitorado(48_728_368) == [2024]
    # Acima ou igual a 50M -> não aciona plano B
    assert ingestao.decidir_anos_eleitorado(50_000_000) == []
    assert ingestao.decidir_anos_eleitorado(55_000_000) == []
    # Já existe eleitorado na Bronze -> não precisa reingerir automaticamente
    assert ingestao.decidir_anos_eleitorado(48_728_368, anos_eleitorado_existentes=[2024]) == []
    # Override explícito sempre prevalece
    assert ingestao.decidir_anos_eleitorado(55_000_000, anos_explicitos=[2022, 2024]) == [2022, 2024]
    assert ingestao.decidir_anos_eleitorado(48_728_368, anos_explicitos=[]) == []


def test_fonte_e_ano_do_caminho_hdfs():
    assert ingestao.fonte_e_ano_do_caminho(
        "/datalake/bronze/tse/ano=2014/_manifesto.json"
    ) == ("tse_comparecimento", "2014")
    assert ingestao.fonte_e_ano_do_caminho(
        "/datalake/bronze/tse_eleitorado/ano=2024/_manifesto.json"
    ) == ("tse_eleitorado", "2024")
    assert ingestao.fonte_e_ano_do_caminho(
        "/datalake/bronze/ibge/_manifesto.json"
    ) == ("ibge", "2012-2024")


def test_ingerir_um_ano_preserva_relatorio_completo_e_aciona_plano_b_auto(tmp_path, monkeypatch):
    # Cenário 1: reingestão de 2014 com Bronze já completa (inclui eleitorado 2024)
    chamadas_fontes = []

    def fake_ingerir_fonte(anos, pasta_base, destino_base, url_template, fonte):
        chamadas_fontes.append((fonte, list(anos)))
        return []

    monkeypatch.setattr(ingestao, "ingerir_fonte", fake_ingerir_fonte)
    monkeypatch.setattr(ingestao, "ler_manifestos_hdfs", lambda: _manifestos_bronze_completos())
    monkeypatch.setattr(ingestao, "REPORTS", tmp_path)

    df = ingestao.ingerir(anos=[2014], incluir_ibge=False, salvar_relatorio=True)

    assert chamadas_fontes == [("tse_comparecimento", [2014])]
    assert int(df[df["fonte"] == "total_tse"].iloc[0]["linhas"]) == 57_668_683
    salvo = (tmp_path / "volume_bronze.csv").read_text(encoding="utf-8")
    assert "57668683" in salvo
    assert "tse_comparecimento,2012," in salvo

    # Cenário 2: Bronze sem eleitorado e comparecimento < 50M -> aciona plano B automaticamente
    chamadas_fontes.clear()
    sem_eleitorado = [m for m in _manifestos_bronze_completos() if m["fonte"] != "tse_eleitorado"]
    estado = {"manifestos": sem_eleitorado}

    def fake_ingerir_fonte_2(anos, pasta_base, destino_base, url_template, fonte):
        chamadas_fontes.append((fonte, list(anos)))
        if fonte == "tse_eleitorado":
            estado["manifestos"] = _manifestos_bronze_completos()
        return []

    monkeypatch.setattr(ingestao, "ingerir_fonte", fake_ingerir_fonte_2)
    monkeypatch.setattr(ingestao, "ler_manifestos_hdfs", lambda: estado["manifestos"])

    df2 = ingestao.ingerir(anos=[2014], incluir_ibge=False, salvar_relatorio=True)

    assert chamadas_fontes == [("tse_comparecimento", [2014]), ("tse_eleitorado", [2024])]
    assert int(df2[df2["fonte"] == "total_tse"].iloc[0]["linhas"]) == 57_668_683





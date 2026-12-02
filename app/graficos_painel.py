"""Gráficos do painel (Plotly), com as convenções da Parte 1: o título diz a conclusão, os eixos têm unidade,
a fonte aparece no rodapé e a paleta é acessível (azul e laranja, nunca vermelho contra verde).

Toda função recebe o DataFrame que a consulta devolveu e calcula, a partir dele, os números que o título
afirma. Os números usam vírgula decimal e ponto de milhar.
"""
from __future__ import annotations

import json
import math
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go

AQUI = Path(__file__).resolve().parent
GEOJSON_UFS = AQUI / "dados" / "ufs.geojson"
RESULTADOS_CSV = AQUI.parent / "benchmarks" / "resultados.csv"

# Paleta de dados do projeto (a mesma de src/graficos.py)
SUPERFICIE = "#fcfcfb"
TINTA = "#0b0b0b"
TINTA_2 = "#52514e"
GRADE = "#e1e0d9"
AZUL = "#2a78d6"
LARANJA = "#eb6834"
CINZA = "#898781"
ESCALA_AZUL = [[0.0, "#cde2fb"], [0.25, "#9ec5f4"], [0.5, "#5598e7"], [0.75, "#256abf"], [1.0, "#0d366b"]]
ORDEM_FAIXA = ["16–17", "18–24", "25–34", "35–44", "45–59", "60–69", "70+"]
NOME_TIPO = {"geral": "Eleição geral", "municipal": "Eleição municipal"}
COR_TIPO = {"geral": AZUL, "municipal": LARANJA}
NOME_TEC = {"spark_sql": "Spark SQL", "supabase": "Supabase", "mongodb_atlas": "MongoDB Atlas",
            "pandas": "pandas", "duckdb": "DuckDB", "spark_local": "Spark local", "spark_cluster": "Spark no cluster"}
COR_TEC = {"spark_sql": CINZA, "supabase": AZUL, "mongodb_atlas": LARANJA,
           "pandas": LARANJA, "duckdb": AZUL, "spark_local": CINZA, "spark_cluster": "#0d366b"}


# --------------------------------------------------------------------------------------------------
# Formatação pt-BR
# --------------------------------------------------------------------------------------------------
def num(valor: float, casas: int = 1, sinal: bool = False) -> str:
    """0,2172 com 1 casa -> '0,2'. Usa o sinal de menos (−); `sinal` põe + nos positivos."""
    texto = f"{abs(valor):,.{casas}f}".replace(",", "X").replace(".", ",").replace("X", ".")
    if valor < 0:
        return "−" + texto
    return ("+" + texto) if sinal and valor > 0 else texto


def pct(fracao: float, casas: int = 1) -> str:
    """Fração 0–1 em porcentagem: 0,2172 -> '21,7%'."""
    return num(100 * fracao, casas) + "%"


def inteiro(n: float) -> str:
    return f"{int(round(n)):,}".replace(",", ".")


def pp(valor: float) -> str:
    """Diferença já em pontos percentuais: -1,47 -> '−1,5 p.p.'."""
    return num(valor, 1, sinal=True) + " p.p."


# --------------------------------------------------------------------------------------------------
# Moldura comum
# --------------------------------------------------------------------------------------------------
def _moldura(fig: go.Figure, titulo: str, fonte: str, altura: int = 430) -> go.Figure:
    fig.update_layout(
        title={"text": titulo, "x": 0, "xanchor": "left", "font": {"size": 17, "color": TINTA}},
        paper_bgcolor=SUPERFICIE,
        plot_bgcolor=SUPERFICIE,
        font={"color": TINTA_2, "size": 13},
        height=altura,
        margin={"l": 60, "r": 20, "t": 100, "b": 90},
        legend={"orientation": "h", "yanchor": "bottom", "y": 1.0, "x": 0},
        annotations=[
            *fig.layout.annotations,
            {"text": f"Fonte: {fonte}", "xref": "paper", "yref": "paper", "x": 0, "y": -0.3, "showarrow": False,
             "xanchor": "left", "font": {"size": 11, "color": CINZA}},
        ],
    )
    return fig


def _eixos(fig: go.Figure) -> None:
    fig.update_xaxes(showgrid=False, linecolor=GRADE, ticks="outside", tickcolor=GRADE)
    fig.update_yaxes(gridcolor=GRADE, zeroline=False)


def texto_legenda(fonte: str, tempo_ms: float, do_cache: bool, amostra: bool) -> str:
    """A legenda de cada gráfico: `fonte · tempo_ms`. Só o número ganha o ponto de milhar (1.234 ms)."""
    ms = f"{tempo_ms:,.0f}".replace(",", ".")
    extra = " · do cache (tempo da consulta original)" if do_cache else ""
    nota = " · amostra de 1%: taxas estimadas, contagens só da amostra" if amostra else ""
    return f"{fonte} · {ms} ms{extra}{nota}"


def rodape_fonte(amostra: bool) -> str:
    if amostra:  # curto, para caber no mapa de meia largura
        return "TSE, perfil do eleitorado; amostra de 1% (taxas estimadas), 2012–2024"
    return "TSE, perfil do eleitorado, base completa (agregadas do data warehouse), 2012–2024"


# --------------------------------------------------------------------------------------------------
# Análises
# --------------------------------------------------------------------------------------------------
PLURAL_TIPO = {"geral": "gerais", "municipal": "municipais"}


def titulo_serie(df: pd.DataFrame, turno: int) -> str:
    """A conclusão da série, sempre entre eleições do mesmo tipo (geral com geral, municipal com municipal).

    Para cada tipo com duas eleições ou mais diz se a taxa subiu ou caiu da primeira à última; um tipo com
    uma eleição só informa a taxa dela. Nunca compara uma eleição geral com uma municipal.
    """
    partes = []
    for tipo, g in df.sort_values("ano").groupby("tipo_eleicao", sort=False):
        plural = PLURAL_TIPO.get(tipo, tipo)
        primeira, ultima = g.iloc[0], g.iloc[-1]
        if len(g) == 1:
            partes.append(f"nas {plural} de {int(primeira['ano'])} foi de {pct(primeira['taxa_abstencao'])}")
        else:
            verbo = "subiu" if ultima["taxa_abstencao"] > primeira["taxa_abstencao"] else "caiu"
            partes.append(f"nas {plural} {verbo} de {pct(primeira['taxa_abstencao'])} ({int(primeira['ano'])}) "
                          f"para {pct(ultima['taxa_abstencao'])} ({int(ultima['ano'])})")
    return f"No {turno}º turno, a abstenção " + "; ".join(partes)


def fig_serie(df: pd.DataFrame, turno: int, amostra: bool) -> go.Figure:
    fig = go.Figure()
    for tipo, g in df.sort_values("ano").groupby("tipo_eleicao"):
        fig.add_trace(go.Scatter(
            x=g["ano"], y=g["taxa_abstencao"], mode="lines+markers+text", name=NOME_TIPO.get(tipo, tipo),
            line={"color": COR_TIPO.get(tipo, CINZA), "width": 3}, marker={"size": 9},
            text=[pct(v) for v in g["taxa_abstencao"]], textposition="top center", textfont={"size": 11, "color": TINTA_2},
            hovertemplate="%{x}: %{y:.1%}<extra>" + NOME_TIPO.get(tipo, tipo) + "</extra>",
        ))
    fig.update_xaxes(title="Ano da eleição", tickmode="array", tickvals=sorted(df["ano"].unique()))
    fig.update_yaxes(title="Taxa de abstenção (% dos aptos)", tickformat=".0%", rangemode="tozero",
                     range=[0, float(df["taxa_abstencao"].max()) * 1.18])
    _eixos(fig)
    return _moldura(fig, titulo_serie(df, turno), rodape_fonte(amostra) + f". {turno}º turno.")


def fig_mapa(df: pd.DataFrame, ano: int, turno: int, amostra: bool) -> go.Figure:
    """Mapa coroplético das UFs; `df` é a consulta `mapa_uf` já reduzida ao ano escolhido."""
    geo = json.loads(GEOJSON_UFS.read_text(encoding="utf-8"))
    d = df.sort_values("taxa_abstencao", ascending=False)
    na_amostra = " (na amostra de 1%, não é o total)" if amostra else ""
    fig = go.Figure(go.Choropleth(
        geojson=geo, featureidkey="properties.sg_uf", locations=d["sg_uf"], z=d["taxa_abstencao"],
        colorscale=ESCALA_AZUL, marker={"line": {"color": SUPERFICIE, "width": 0.8}},
        colorbar={"title": {"text": "Taxa de<br>abstenção"}, "tickformat": ".0%", "thickness": 14, "len": 0.7},
        customdata=d[["qt_aptos", "qt_abstencao"]].to_numpy(),
        hovertemplate="<b>%{location}</b><br>Taxa: %{z:.1%}<br>Aptos" + na_amostra + ": %{customdata[0]:,}<br>"
                      "Abstenções" + na_amostra + ": %{customdata[1]:,}<extra></extra>",
    ))
    fig.update_geos(fitbounds="locations", visible=False, bgcolor=SUPERFICIE)
    alto, baixo = d.iloc[0], d.iloc[-1]
    if len(d) > 1:
        titulo = (f"{alto['sg_uf']} tem a maior abstenção em {ano} ({pct(alto['taxa_abstencao'])}) e "
                  f"{baixo['sg_uf']} a menor ({pct(baixo['taxa_abstencao'])})")
    else:
        titulo = f"{alto['sg_uf']} teve abstenção de {pct(alto['taxa_abstencao'])} em {ano}"
    fig.update_layout(margin={"l": 0, "r": 0, "t": 100, "b": 90})
    return _moldura(fig, titulo, rodape_fonte(amostra) + f". {turno}º turno de {ano}.", 470)


def fig_ranking(df: pd.DataFrame, ano: int, turno: int, amostra: bool) -> go.Figure:
    """Barras horizontais com as UFs da maior para a menor abstenção; `df` é o `ranking_uf` do ano escolhido."""
    d = df.sort_values("posicao", ascending=False)  # a maior fica no topo do gráfico
    cores = [LARANJA if p == d["posicao"].min() else AZUL for p in d["posicao"]]
    fig = go.Figure(go.Bar(
        x=d["taxa_abstencao"], y=d["sg_uf"], orientation="h", marker={"color": cores},
        text=[pct(v) for v in d["taxa_abstencao"]], textposition="outside", cliponaxis=False,
        customdata=d["posicao"], hovertemplate="%{y}: %{x:.1%} (%{customdata}º lugar)<extra></extra>",
    ))
    fig.update_xaxes(title="Taxa de abstenção (% dos aptos)", tickformat=".0%", gridcolor=GRADE,
                     range=[0, float(d["taxa_abstencao"].max()) * 1.2])
    fig.update_yaxes(title="", showgrid=False, type="category")
    topo = d.iloc[-1]
    titulo = f"{topo['sg_uf']} lidera o ranking de abstenção em {ano}, com {pct(topo['taxa_abstencao'])}"
    return _moldura(fig, titulo, rodape_fonte(amostra) + f". {turno}º turno de {ano}.", max(430, 22 * len(d) + 170))


def titulo_perfil(d: pd.DataFrame) -> str:
    """Maior e menor faixa da última eleição; com uma faixa só (filtro), informa apenas a taxa dela."""
    ultimo = int(d["ano"].max())
    do_ano = d[d["ano"] == ultimo].sort_values("taxa_abstencao")
    alta, baixa = do_ano.iloc[-1], do_ano.iloc[0]
    if len(do_ano) == 1:
        return f"Em {ultimo}, a abstenção entre {alta['faixa_etaria_agrupada']} anos é de {pct(alta['taxa_abstencao'])}"
    return (f"Em {ultimo}, a abstenção é maior entre {alta['faixa_etaria_agrupada']} anos ({pct(alta['taxa_abstencao'])}) "
            f"e menor entre {baixa['faixa_etaria_agrupada']} ({pct(baixa['taxa_abstencao'])})")


def fig_perfil(df: pd.DataFrame, turno: int, amostra: bool) -> go.Figure:
    """Mapa de calor faixa etária × eleição. A faixa "NÃO INFORMADO" (poucos eleitores) fica fora do desenho."""
    d = df[df["faixa_etaria_agrupada"].isin(ORDEM_FAIXA)]
    tab = d.pivot(index="faixa_etaria_agrupada", columns="ano", values="taxa_abstencao").reindex(
        [f for f in ORDEM_FAIXA if f in set(d["faixa_etaria_agrupada"])])
    fig = go.Figure(go.Heatmap(
        z=tab.to_numpy(), x=[str(a) for a in tab.columns], y=list(tab.index), colorscale=ESCALA_AZUL,
        text=[[pct(v) if pd.notna(v) else "" for v in linha] for linha in tab.to_numpy()], texttemplate="%{text}",
        colorbar={"title": {"text": "Taxa de<br>abstenção"}, "tickformat": ".0%", "thickness": 14},
        hovertemplate="Faixa %{y}, %{x}: %{z:.1%}<extra></extra>", xgap=2, ygap=2,
    ))
    fig.update_xaxes(title="Ano da eleição", type="category")
    fig.update_yaxes(title="Faixa etária (anos)", autorange="reversed", type="category")
    return _moldura(fig, titulo_perfil(d), rodape_fonte(amostra) + f". {turno}º turno; 16–17 e 70+ têm voto facultativo.")


# --------------------------------------------------------------------------------------------------
# Desempenho (benchmarks/resultados.csv)
# --------------------------------------------------------------------------------------------------
def carregar_resultados(caminho: Path = RESULTADOS_CSV) -> pd.DataFrame:
    """Lê o CSV de resultados. `tempo_s` vira número (as falhas, como `falha_memoria`, viram NaN e ficam em `falha`)."""
    d = pd.read_csv(caminho, encoding="utf-8")
    d["tempo"] = pd.to_numeric(d["tempo_s"], errors="coerce")
    d["falha"] = d["tempo"].isna()
    d["fracao"] = pd.to_numeric(d["fracao_dados"], errors="coerce")
    d["fria"] = d["fria"].astype(str).str.lower().eq("true")
    return d


def _mediana_quente(d: pd.DataFrame, por: list[str]) -> pd.DataFrame:
    """Mediana das execuções quentes (a primeira, fria, fica de fora, como manda o protocolo)."""
    return d[~d["fria"] & ~d["falha"]].groupby(por, as_index=False)["tempo"].median()


def fig_e9(res: pd.DataFrame) -> go.Figure:
    e9 = res[res["experimento"] == "E9"]
    m = _mediana_quente(e9, ["consulta", "tecnologia"])
    ordem = [f"C{i}" for i in range(1, 11)]
    fig = go.Figure()
    for tec in ("spark_sql", "supabase", "mongodb_atlas"):
        g = m[m["tecnologia"] == tec].set_index("consulta").reindex(ordem)
        fig.add_trace(go.Bar(name=NOME_TEC[tec], x=ordem, y=g["tempo"], marker={"color": COR_TEC[tec]},
                             hovertemplate="%{x}: %{y:.2f} s<extra>" + NOME_TEC[tec] + "</extra>"))
    p = m.pivot(index="consulta", columns="tecnologia", values="tempo")
    n_supa = int((p["supabase"] == p.min(axis=1)).sum())
    pior = p["mongodb_atlas"].idxmax()
    titulo = (f"O Supabase foi o mais rápido em {n_supa} das {len(p)} consultas; "
              f"a {pior} no MongoDB levou {num(p.loc[pior, 'mongodb_atlas'], 1)} s")
    fig.update_layout(barmode="group")
    fig.update_xaxes(title="Consulta (C1–C10, sobre o recorte de 1%)")
    fig.update_yaxes(title="Tempo, mediana das execuções quentes (s, escala log)", type="log",
                     tickvals=[0.1, 0.2, 0.5, 1, 2, 5, 10], ticktext=["0,1", "0,2", "0,5", "1", "2", "5", "10"])
    _eixos(fig)
    return _moldura(fig, titulo, "benchmarks/resultados.csv, E9. O tempo da nuvem inclui a rede (cerca de 20 ms).")


def fig_e1(res: pd.DataFrame) -> go.Figure:
    e1 = res[res["experimento"] == "E1"]
    m = _mediana_quente(e1, ["tecnologia", "fracao"])
    fig = go.Figure()
    for tec in ("pandas", "spark_local", "spark_cluster", "duckdb"):
        g = m[m["tecnologia"] == tec].sort_values("fracao")
        fig.add_trace(go.Scatter(x=g["fracao"], y=g["tempo"], mode="lines+markers", name=NOME_TEC[tec],
                                 line={"color": COR_TEC[tec], "width": 3, "dash": "dash" if tec == "spark_local" else "solid"},
                                 marker={"size": 8}, hovertemplate="%{x:.0%} dos dados: %{y:.1f} s<extra>" + NOME_TEC[tec] + "</extra>"))
    falhas = e1[e1["falha"]]
    if len(falhas):
        quem = falhas.iloc[0]
        base = m[(m["tecnologia"] == quem["tecnologia"])].sort_values("fracao").iloc[-1]
        # em eixo log, o Plotly pede a posição da anotação em log10
        fig.add_annotation(x=math.log10(base["fracao"]), y=math.log10(base["tempo"]),
                           text=f"{NOME_TEC[quem['tecnologia']]} parou por falta de memória com 100% dos dados",
                           showarrow=True, arrowhead=2, ax=-10, ay=-55, font={"size": 11, "color": TINTA}, xref="x", yref="y")
    d, s = m[m["tecnologia"] == "duckdb"].set_index("fracao")["tempo"], m[m["tecnologia"] == "spark_cluster"].set_index("fracao")["tempo"]
    titulo = (f"Com 100% dos dados, o DuckDB levou {num(d[1.0], 0)} s e o Spark no cluster {num(s[1.0], 0)} s; "
              "o tempo cresce quase linear com o volume")
    fig.update_xaxes(title="Fração dos dados da Bronze (escala log)", type="log", tickvals=[0.1, 0.25, 0.5, 1.0],
                     ticktext=["10%", "25%", "50%", "100%"])
    fig.update_yaxes(title="Tempo, mediana das execuções quentes (s, escala log)", type="log",
                     tickvals=[2, 5, 10, 20, 50, 100], ticktext=["2", "5", "10", "20", "50", "100"])
    _eixos(fig)
    return _moldura(fig, titulo, "benchmarks/resultados.csv, E1 (da Bronze ao agregado). pandas sem ponto em 100%: falta de memória.")


def fig_e3(res: pd.DataFrame) -> go.Figure:
    e3 = res[res["experimento"] == "E3"]
    m = _mediana_quente(e3, ["executores"]).sort_values("executores")
    um = float(m.loc[m["executores"] == 1, "tempo"].iloc[0])
    m["speedup"] = um / m["tempo"]
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=m["executores"], y=m["executores"], mode="lines", name="Ideal (speedup = executores)",
                             line={"color": CINZA, "dash": "dot"}))
    fig.add_trace(go.Scatter(x=m["executores"], y=m["speedup"], mode="lines+markers+text", name="Medido", line={"color": AZUL, "width": 3},
                             text=[num(v, 2) + "×" for v in m["speedup"]], textposition="bottom right"))
    ultimo = m.iloc[-1]
    titulo = f"Com {int(ultimo['executores'])} executores o ganho foi de {num(ultimo['speedup'], 2)}×, abaixo do ideal de {int(ultimo['executores'])}×"
    fig.update_xaxes(title="Executores Spark (1 núcleo cada)", tickvals=list(m["executores"]))
    fig.update_yaxes(title="Speedup (tempo com 1 executor ÷ tempo com n)")
    _eixos(fig)
    return _moldura(fig, titulo, "benchmarks/resultados.csv, E3 (carga de referência, 25% dos dados).")


def fig_e4(res: pd.DataFrame) -> go.Figure:
    e4 = res[(res["experimento"] == "E4") & (res["consulta"] == "escrita")]
    t = e4.groupby("formato", as_index=False)["tamanho_mb"].first()
    ordem = ["csv", "parquet_snappy", "parquet_zstd"]
    nomes = {"csv": "CSV", "parquet_snappy": "Parquet (snappy)", "parquet_zstd": "Parquet (zstd)"}
    t = t.set_index("formato").reindex(ordem).reset_index()
    fig = go.Figure(go.Bar(x=[nomes[f] for f in t["formato"]], y=t["tamanho_mb"], marker={"color": [LARANJA, AZUL, AZUL]},
                           text=[num(v, 0) + " MB" for v in t["tamanho_mb"]], textposition="outside"))
    csv, zstd = float(t.loc[0, "tamanho_mb"]), float(t.loc[2, "tamanho_mb"])
    titulo = f"O Parquet com zstd ocupa {num(csv / zstd, 1)}× menos espaço que o CSV ({num(zstd, 0)} MB contra {num(csv, 0)} MB)"
    fig.update_xaxes(title="Formato de gravação")
    fig.update_yaxes(title="Tamanho em disco (MB)", range=[0, csv * 1.15])
    _eixos(fig)
    return _moldura(fig, titulo, "benchmarks/resultados.csv, E4 (fato de 43,4 milhões de linhas).")

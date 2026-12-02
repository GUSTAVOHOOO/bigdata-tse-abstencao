"""Figuras da Parte 2: seis análises que só a base ampliada (2012–2024) responde e cinco gráficos de desempenho.

As análises leem os resultados completos da Gold (reports/consultas_gold/*.csv e as agregadas em
data/gold/servico/), nunca a amostra de 1%; os gráficos de desempenho leem benchmarks/resultados.csv.
O estilo (título que afirma a conclusão, eixos com unidade, fonte no rodapé, paleta acessível) é o de
src/graficos.py, de onde vêm os helpers de moldura, rodapé, paleta e formatação pt-BR.

Regras de leitura que valem aqui, como na Gold: a taxa é Σ abstenção ÷ Σ aptos dentro de um turno (1º turno,
salvo quando a figura trata de turnos) e nenhuma taxa é média de taxas. As figuras de desempenho usam só as
execuções quentes (a fria fica de fora), com a mediana e o intervalo interquartil; falhas aparecem como falhas.

Execução (gera as 11 figuras e o mapa interativo):
    .venv/Scripts/python.exe src/graficos_p2.py
"""
from __future__ import annotations

import re
import sys
import textwrap
from pathlib import Path

if __package__ in (None, ""):  # execução direta: src/graficos_p2.py
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import geopandas as gpd  # noqa: E402
import matplotlib.colors as mcolors  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import plotly.graph_objects as go  # noqa: E402
from matplotlib.cm import ScalarMappable  # noqa: E402
from matplotlib.figure import Figure  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402
from matplotlib.ticker import FuncFormatter, MultipleLocator  # noqa: E402

from src.config import FIGURAS, GOLD, RAIZ, REPORTS  # noqa: E402
from src.graficos import (AZUL, BASE, CMAP_SEQ, DPI, GRADE, LARANJA, ORDEM_ESCOLARIDADE, ORDEM_FAIXA,  # noqa: E402
                          SUPERFICIE, TINTA, TINTA_2, TINTA_3, VERMELHO, _eixos_limpos, _fmt_pct, _inteiro,
                          _moldura, _num, _pct, _pp, _rodape)

CONSULTAS = REPORTS / "consultas_gold"
SERVICO = GOLD / "servico"
GEOJSON_UFS = RAIZ / "app" / "dados" / "ufs.geojson"
RESULTADOS_CSV = RAIZ / "benchmarks" / "resultados.csv"

ANOS = [2012, 2014, 2016, 2018, 2020, 2022, 2024]
AZUL_ESCURO = "#0d366b"
CINZA_SERIE = "#b5b4aa"      # séries de contexto, atrás das destacadas
FONTE_GOLD = "Fonte: TSE e IBGE; Gold da Parte 2 (base completa, 2012–2024, sem o exterior)."
NOME_TEC = {"spark_sql": "Spark SQL", "supabase": "Supabase", "mongodb_atlas": "MongoDB Atlas", "pandas": "pandas",
            "duckdb": "DuckDB", "spark_local": "Spark local", "spark_cluster": "Spark no cluster"}
COR_TEC = {"pandas": LARANJA, "duckdb": AZUL, "spark_local": TINTA_3, "spark_cluster": AZUL_ESCURO,
           "spark_sql": TINTA_3, "supabase": AZUL, "mongodb_atlas": LARANJA}
TITULOS: dict[str, str] = {}  # nome do arquivo (sem .png) -> título da figura, para conferir sem abrir a imagem


# ---------------------------------------------------------------------------------------------
# Funções puras (testadas)
# ---------------------------------------------------------------------------------------------

def taxa_pooled(df: pd.DataFrame) -> float:
    """Taxa de um conjunto de linhas: soma as contagens e só então divide (a média das taxas pesaria errado)."""
    aptos = df["qt_aptos"].sum()
    return float(df["qt_abstencao"].sum() / aptos) if aptos else float("nan")


def taxa_movel_uf(uf: pd.DataFrame, janela: int = 3) -> pd.DataFrame:
    """Taxa móvel por UF: Σ abstenção ÷ Σ aptos das últimas `janela` eleições (1º turno). Sem a janela completa
    a taxa é nula. É razão de somas, não média de taxas, então eleições maiores pesam mais."""
    partes = []
    for sg, g in uf.sort_values("ano").groupby("sg_uf"):
        soma = g[["qt_aptos", "qt_abstencao"]].rolling(janela, min_periods=janela).sum()
        partes.append(pd.DataFrame({"sg_uf": sg, "ano": g["ano"].values,
                                    "taxa_movel": (soma["qt_abstencao"] / soma["qt_aptos"]).values}))
    return pd.concat(partes, ignore_index=True)


def carregar_resultados(origem: Path | str | pd.DataFrame = RESULTADOS_CSV) -> pd.DataFrame:
    """Resultados do benchmark com `tempo` numérico (falhas viram NaN e `falha`), `fracao` numérica e `fria` booleana."""
    d = origem.copy() if isinstance(origem, pd.DataFrame) else pd.read_csv(origem, encoding="utf-8")
    d["tempo"] = pd.to_numeric(d["tempo_s"], errors="coerce")
    d["falha"] = d["tempo"].isna()
    d["fracao"] = pd.to_numeric(d["fracao_dados"], errors="coerce")
    d["fria"] = d["fria"].astype(str).str.lower().eq("true")
    return d


def resumo_quente(d: pd.DataFrame, por: list[str]) -> pd.DataFrame:
    """Mediana, quartis e contagem das execuções quentes por grupo. A fria fica de fora; as falhas não somem:
    `falhas` conta as quentes que falharam e `n` as que deram tempo."""
    quentes = d[~d["fria"]]
    g = quentes.groupby(por, dropna=False)["tempo"]
    r = pd.DataFrame({"mediana": g.median(), "q25": g.quantile(0.25), "q75": g.quantile(0.75), "n": g.count()})
    r["falhas"] = quentes.groupby(por, dropna=False)["falha"].sum()
    return r.reset_index()


def speedup_por_executores(e3: pd.DataFrame) -> pd.DataFrame:
    """Speedup = mediana com 1 executor ÷ mediana com n. A faixa vem dos quartis do tempo com n executores."""
    m = resumo_quente(e3, ["executores"]).sort_values("executores").reset_index(drop=True)
    um = float(m.loc[m["executores"] == 1, "mediana"].iloc[0])
    m["speedup"] = um / m["mediana"]
    m["speedup_min"] = um / m["q75"]
    m["speedup_max"] = um / m["q25"]
    m["eficiencia"] = m["speedup"] / m["executores"]
    return m


# ---------------------------------------------------------------------------------------------
# Moldura, leitura de dados e gravação
# ---------------------------------------------------------------------------------------------

def _csv(nome: str) -> pd.DataFrame:
    return pd.read_csv(CONSULTAS / f"{nome}.csv", encoding="utf-8")


def _agg_uf() -> pd.DataFrame:
    return pd.read_parquet(SERVICO / "agg_uf_eleicao_turno.parquet")


def _agg_municipio() -> pd.DataFrame:
    return pd.read_parquet(SERVICO / "agg_municipio_eleicao_turno.parquet")


def _tipo(ano: int) -> str:
    return "municipal" if int(ano) % 4 == 0 else "geral"


def _rotulo_ano(ano: int) -> str:
    return f"{int(ano)}\n{_tipo(ano)}"


def _fig(largura: float, altura: float) -> Figure:
    return Figure(figsize=(largura, altura), facecolor=SUPERFICIE)


def _rodape_p2(fig: Figure, texto: str) -> float:
    """Escreve o rodapé e devolve a fração de altura que ele ocupa (para os eixos começarem acima)."""
    _rodape(fig, texto)
    linhas = len(textwrap.wrap(texto, int(fig.get_figwidth() * 13.5)))
    return 0.02 + (0.115 * linhas + 0.06) / fig.get_figheight()


def _fundo(fig: Figure, base: float, polegadas: float = 1.0) -> float:
    """Borda inferior dos eixos: acima do rodapé (`base`) com folga para rótulos de marca e título do eixo x."""
    return base + polegadas / fig.get_figheight()


def _fmt_num(casas: int = 0) -> FuncFormatter:
    return FuncFormatter(lambda v, _: _num(v, casas))


def _salvar(fig: Figure, nome: str, titulo: str, pasta: Path | None) -> Path:
    destino = Path(pasta) if pasta is not None else FIGURAS
    destino.mkdir(parents=True, exist_ok=True)
    TITULOS[nome] = titulo
    caminho = destino / f"{nome}.png"
    fig.savefig(caminho, dpi=DPI, facecolor=SUPERFICIE)
    return caminho


def _rotulo_fim(ax, x: float, ys: dict[str, float], minimo: float, **kw) -> None:
    """Rótulos à direita das séries, espaçados em `minimo` (unidades do eixo y) para não se sobreporem."""
    ordenado = sorted(ys.items(), key=lambda kv: kv[1])
    pos = [v for _, v in ordenado]
    for i in range(1, len(pos)):
        pos[i] = max(pos[i], pos[i - 1] + minimo)
    for i in range(len(pos) - 2, -1, -1):  # empurra de volta se o topo passou do espaço
        pos[i] = min(pos[i], pos[i + 1] - minimo)
    for (nome, v), p in zip(ordenado, pos):
        ax.annotate(nome, (x, v), xytext=(x + 0.6, p), textcoords="data", va="center", fontsize=kw.get("fontsize", 8.5),
                    color=kw.get("cor", TINTA_2), arrowprops={"arrowstyle": "-", "color": GRADE, "lw": 0.8})


# ---------------------------------------------------------------------------------------------
# Análise 1: série 2012–2024, eleições gerais × municipais
# ---------------------------------------------------------------------------------------------

def titulo_serie(c01: pd.DataFrame) -> str:
    """Título da série: taxa do 1º turno no primeiro e no último ano, e o pico."""
    t1 = c01[c01["nr_turno"] == 1].set_index("ano")["taxa_abstencao"]
    pico = t1.idxmax()
    return (f"A abstenção no 1º turno passou de {_pct(t1.iloc[0])} em {t1.index[0]} para {_pct(t1.iloc[-1])} em "
            f"{t1.index[-1]}, com pico de {_pct(t1.max())} em {pico}")


def fig_p2_01_serie_geral_municipal(c01: pd.DataFrame | None = None, pasta: Path | None = None) -> Path:
    c01 = _csv("C01") if c01 is None else c01
    t1 = c01[c01["nr_turno"] == 1].sort_values("ano")
    titulo = titulo_serie(t1)
    por_tipo = {k: g.set_index("ano")["taxa_abstencao"] for k, g in t1.groupby("tipo_eleicao")}
    sub = ("Taxa = abstenções ÷ eleitores aptos, 1º turno, sem o exterior. Eleições municipais (laranja): "
           f"{_pct(por_tipo['municipal'].iloc[0])} em {por_tipo['municipal'].index[0]} e "
           f"{_pct(por_tipo['municipal'].iloc[-1])} em {por_tipo['municipal'].index[-1]}. Eleições gerais (azul): "
           f"{_pct(por_tipo['geral'].iloc[0])} em {por_tipo['geral'].index[0]} e "
           f"{_pct(por_tipo['geral'].iloc[-1])} em {por_tipo['geral'].index[-1]}.")
    fig = _fig(10.5, 6.6)
    topo = _moldura(fig, titulo, sub)
    base = _rodape_p2(fig, FONTE_GOLD + " Consulta C1. O 2º turno não entra: a taxa dele tem outro universo de eleitores.")
    fundo = _fundo(fig, base, 1.05)
    ax = fig.add_axes([0.08, fundo, 0.88, topo - fundo - 0.03])
    _eixos_limpos(ax, "y")
    ax.plot(t1["ano"], t1["taxa_abstencao"], color=BASE, lw=1.2, zorder=2)  # liga as eleições na ordem do tempo
    for tipo, cor, nome in [("geral", AZUL, "Eleições gerais"), ("municipal", LARANJA, "Eleições municipais")]:
        s = por_tipo[tipo]
        ax.scatter(s.index, s.values, s=95, color=cor, edgecolor=SUPERFICIE, linewidth=2, zorder=4, label=nome)
        for x, y in s.items():
            ax.annotate(_pct(y), (x, y), textcoords="offset points", xytext=(0, 11), ha="center", fontsize=9.5,
                        color=TINTA)
    ax.set_xticks(list(t1["ano"]))
    ax.set_xticklabels([_rotulo_ano(a) for a in t1["ano"]])
    ax.set_xlim(t1["ano"].min() - 1, t1["ano"].max() + 1)
    ax.yaxis.set_major_locator(MultipleLocator(0.02))
    ax.yaxis.set_major_formatter(_fmt_pct(0))
    ax.set_ylim(0.12, 0.27)
    ax.set_ylabel("Taxa de abstenção, 1º turno (% dos aptos)", fontsize=9, color=TINTA_2)
    ax.set_xlabel("Eleição", fontsize=9, color=TINTA_2)
    ax.legend(loc="upper left", frameon=False, fontsize=9, labelcolor=TINTA_2)
    return _salvar(fig, "p2_01_serie_geral_municipal", titulo, pasta)


# ---------------------------------------------------------------------------------------------
# Análise 2: coroplético por UF (PNG com sete mapas + HTML interativo)
# ---------------------------------------------------------------------------------------------

def _uf_t1(uf: pd.DataFrame) -> pd.DataFrame:
    return uf[(uf["nr_turno"] == 1) & (~uf["exterior"]) & (uf["sg_uf"] != "ZZ")].copy()


def _regioes_ano(uf1: pd.DataFrame, ano: int) -> pd.Series:
    d = uf1[uf1["ano"] == ano]
    g = d.groupby("nm_regiao")[["qt_aptos", "qt_abstencao"]].sum()
    return (g["qt_abstencao"] / g["qt_aptos"]).sort_values()


def titulo_mapa(uf1: pd.DataFrame) -> str:
    """Título do mapa: extremos entre as UFs e entre as regiões na última eleição."""
    ano = int(uf1["ano"].max())
    d = uf1[uf1["ano"] == ano].dropna(subset=["taxa_abstencao"]).sort_values("taxa_abstencao")
    reg = _regioes_ano(uf1, ano)
    return (f"Em {ano} a abstenção por UF foi de {_pct(d.iloc[0]['taxa_abstencao'])} ({d.iloc[0]['sg_uf']}) a "
            f"{_pct(d.iloc[-1]['taxa_abstencao'])} ({d.iloc[-1]['sg_uf']}); por região, a maior foi a do "
            f"{reg.index[-1]} ({_pct(reg.iloc[-1])}) e a menor, a do {reg.index[0]} ({_pct(reg.iloc[0])})")


def figura_mapa_interativo(uf: pd.DataFrame, geojson: Path | str = GEOJSON_UFS) -> go.Figure:
    """Coroplético Plotly por UF com seletor de eleição (1º turno). Mesma geometria e escala do painel."""
    import json
    gj = json.loads(Path(geojson).read_text(encoding="utf-8"))
    uf1 = _uf_t1(uf)
    zmin, zmax = float(uf1["taxa_abstencao"].min()), float(uf1["taxa_abstencao"].max())
    escala = [[0.0, "#cde2fb"], [0.25, "#9ec5f4"], [0.5, "#5598e7"], [0.75, "#256abf"], [1.0, "#0d366b"]]
    anos = sorted(uf1["ano"].unique())

    def traco(ano: int, colorbar: bool) -> go.Choropleth:
        d = uf1[uf1["ano"] == ano]
        custom = np.column_stack([d["nm_regiao"], d["qt_aptos"].map(_inteiro), d["qt_abstencao"].map(_inteiro)])
        return go.Choropleth(
            geojson=gj, featureidkey="properties.sg_uf", locations=d["sg_uf"], z=d["taxa_abstencao"] * 100,
            zmin=zmin * 100, zmax=zmax * 100, colorscale=escala, marker_line_color=SUPERFICIE, marker_line_width=0.6,
            customdata=custom, showscale=colorbar,
            colorbar={"title": {"text": "Abstenção (%)", "side": "top"}, "ticksuffix": "%", "thickness": 14, "len": 0.6},
            hovertemplate=("<b>%{location}</b> (%{customdata[0]})<br>Abstenção: %{z:.1f}%<br>"
                           "Aptos: %{customdata[1]}<br>Abstenções: %{customdata[2]}<extra>" + str(ano) + "</extra>"))

    fig = go.Figure(data=[traco(anos[-1], True)],
                    frames=[go.Frame(data=[traco(a, False)], name=str(a)) for a in anos])
    passos = [{"label": f"{a} · {_tipo(a)}", "method": "animate",
               "args": [[str(a)], {"mode": "immediate", "frame": {"duration": 0, "redraw": True},
                                   "transition": {"duration": 0}}]} for a in anos]
    fig.update_layout(
        sliders=[{"active": len(anos) - 1, "steps": passos, "currentvalue": {"prefix": "Eleição: "},
                  "pad": {"t": 20}}],
        title={"text": ("Abstenção por UF no 1º turno, de 2012 a 2024<br><sup>Taxa = abstenções ÷ aptos, sem o exterior. "
                        "O DF não vota nas eleições municipais. Fonte: TSE e IBGE; Gold da Parte 2</sup>"),
               "x": 0.02, "font": {"size": 17, "color": TINTA}},
        paper_bgcolor=SUPERFICIE, font={"color": TINTA_2}, margin={"l": 10, "r": 10, "t": 90, "b": 10}, height=640)
    fig.update_geos(fitbounds="locations", visible=False, bgcolor=SUPERFICIE)
    return fig


def fig_p2_02_mapa_uf_por_eleicao(uf: pd.DataFrame | None = None, geojson: Path | str = GEOJSON_UFS,
                                  pasta: Path | None = None) -> Path:
    uf = _agg_uf() if uf is None else uf
    uf1 = _uf_t1(uf)
    titulo = titulo_mapa(uf1)
    destino = Path(pasta) if pasta is not None else FIGURAS
    destino.mkdir(parents=True, exist_ok=True)
    figura_mapa_interativo(uf, geojson).write_html(destino / "p2_mapa_interativo.html", include_plotlyjs=True,
                                                   full_html=True)

    geo = gpd.read_file(geojson)
    anos = sorted(uf1["ano"].unique())
    vmin, vmax = float(uf1["taxa_abstencao"].min()), float(uf1["taxa_abstencao"].max())
    norm = mcolors.Normalize(vmin=vmin, vmax=vmax)
    colunas = 4
    linhas = int(np.ceil((len(anos) + 1) / colunas))
    fig = _fig(13, 3.1 * linhas + 2.1)
    topo = _moldura(fig, titulo, "Taxa de abstenção do 1º turno por UF (abstenções ÷ aptos), uma eleição por mapa, "
                                 "na mesma escala de cor. Cinza: UF sem eleição (o DF não vota nas municipais).")
    base = _rodape_p2(fig, FONTE_GOLD + " Malha das UFs: a do painel (app/dados/ufs.geojson). Mapa interativo com "
                           "seletor de eleição em reports/figuras/p2_mapa_interativo.html.")
    area_h = (topo - base - 0.02) / linhas
    area_w = 0.94 / colunas
    for i, ano in enumerate(anos):
        r, c = divmod(i, colunas)
        ax = fig.add_axes([0.03 + c * area_w, topo - (r + 1) * area_h, area_w * 0.97, area_h * 0.86])
        j = geo.merge(uf1[uf1["ano"] == ano][["sg_uf", "taxa_abstencao"]], on="sg_uf", how="left")
        j.plot(column="taxa_abstencao", cmap=CMAP_SEQ, norm=norm, ax=ax, linewidth=0.3, edgecolor=SUPERFICIE,
               missing_kwds={"color": GRADE, "edgecolor": SUPERFICIE})
        ax.set_axis_off()
        ax.set_title(f"{ano} · {_tipo(ano)}", fontsize=10.5, color=TINTA, loc="left", pad=2)
        nac = taxa_pooled(uf1[uf1["ano"] == ano])
        ax.text(0.02, 0.02, f"Brasil: {_pct(nac)}", transform=ax.transAxes, fontsize=8.5, color=TINTA_2)
    r, c = divmod(len(anos), colunas)
    cax = fig.add_axes([0.03 + c * area_w + 0.02, topo - (r + 1) * area_h + area_h * 0.45, area_w * 0.8, 0.022])
    cb = fig.colorbar(ScalarMappable(norm=norm, cmap=CMAP_SEQ), cax=cax, orientation="horizontal")
    cb.outline.set_visible(False)
    cb.ax.tick_params(labelsize=8.5, colors=TINTA_2, length=0)
    cb.ax.xaxis.set_major_formatter(_fmt_pct(0))
    cb.set_label("Taxa de abstenção (% dos aptos)", fontsize=9, color=TINTA_2)
    return _salvar(fig, "p2_02_mapa_uf_por_eleicao", titulo, pasta)


# ---------------------------------------------------------------------------------------------
# Análise 3: mapa de calor faixa etária × eleição
# ---------------------------------------------------------------------------------------------

def titulo_calor_faixa(m: pd.DataFrame) -> str:
    """Título do mapa de calor: a faixa de maior abstenção e a razão com a de menor, na última eleição (m: faixa × ano)."""
    ano = m.columns[-1]
    maior = m[ano].idxmax()
    menor = m[ano].idxmin()
    sempre = bool((m.idxmax(axis=0) == maior).all())
    frase = "em todas as eleições" if sempre else f"em {ano}"
    return (f"A faixa de {maior} anos tem a maior abstenção {frase}: {_pct(m.loc[maior, ano])} em {ano}, "
            f"{_num(m.loc[maior, ano] / m.loc[menor, ano], 1)} vezes a de {menor} anos ({_pct(m.loc[menor, ano])})")


def fig_p2_03_calor_faixa_eleicao(c03: pd.DataFrame | None = None, pasta: Path | None = None) -> Path:
    c03 = _csv("C03") if c03 is None else c03
    d = c03[(c03["nr_turno"] == 1) & (c03["faixa_etaria_agrupada"].isin(ORDEM_FAIXA))]
    m = d.pivot(index="faixa_etaria_agrupada", columns="ano", values="taxa_abstencao").reindex(ORDEM_FAIXA)
    titulo = titulo_calor_faixa(m)
    sub = ("Taxa de abstenção do 1º turno por faixa etária (abstenções ÷ aptos da faixa). O voto é facultativo aos "
           "16–17 anos e a partir dos 70; a faixa sem idade informada fica fora.")
    fig = _fig(10.8, 6.4)
    topo = _moldura(fig, titulo, sub)
    base = _rodape_p2(fig, FONTE_GOLD + " Consulta C3.")
    fundo = _fundo(fig, base, 1.0)
    ax = fig.add_axes([0.13, fundo, 0.72, topo - fundo - 0.03])
    vmin, vmax = float(np.nanmin(m.values)), float(np.nanmax(m.values))
    norm = mcolors.Normalize(vmin=vmin, vmax=vmax)
    ax.imshow(m.values, cmap=CMAP_SEQ, norm=norm, aspect="auto")
    for i in range(m.shape[0]):
        for j in range(m.shape[1]):
            v = m.values[i, j]
            ax.text(j, i, _pct(v), ha="center", va="center", fontsize=9.5,
                    color="#ffffff" if norm(v) > 0.55 else TINTA)
    ax.set_xticks(range(m.shape[1]))
    ax.set_xticklabels([_rotulo_ano(a) for a in m.columns])
    ax.set_yticks(range(m.shape[0]))
    ax.set_yticklabels([f"{f} anos" for f in m.index])
    ax.tick_params(length=0, labelsize=9.5, colors=TINTA_2)
    for lado in ax.spines.values():
        lado.set_visible(False)
    ax.set_ylabel("Faixa etária", fontsize=9, color=TINTA_2)
    ax.set_xlabel("Eleição", fontsize=9, color=TINTA_2)
    cax = fig.add_axes([0.89, fundo + 0.05, 0.02, topo - fundo - 0.10])
    cb = fig.colorbar(ScalarMappable(norm=norm, cmap=CMAP_SEQ), cax=cax)
    cb.outline.set_visible(False)
    cb.ax.tick_params(labelsize=8.5, colors=TINTA_2, length=0)
    cb.ax.yaxis.set_major_formatter(_fmt_pct(0))
    cb.set_label("Taxa de abstenção (% dos aptos)", fontsize=9, color=TINTA_2)
    return _salvar(fig, "p2_03_calor_faixa_eleicao", titulo, pasta)


# ---------------------------------------------------------------------------------------------
# Análise 4: escolaridade × eleição
# ---------------------------------------------------------------------------------------------

def titulo_escolaridade(m: pd.DataFrame) -> str:
    """Título das linhas por escolaridade: faixa de variação do extremo de baixo (analfabeto) e do de cima (superior)."""
    a, s = m.loc["ANALFABETO"], m.loc["SUPERIOR COMPLETO"]
    return (f"Os analfabetos se abstiveram entre {_pct(a.min(), 0)} e {_pct(a.max(), 0)} nas {m.shape[1]} eleições; "
            f"os com superior completo, entre {_pct(s.min(), 0)} e {_pct(s.max(), 0)}")


def fig_p2_04_escolaridade_eleicao(c04: pd.DataFrame | None = None, pasta: Path | None = None) -> Path:
    c04 = _csv("C04") if c04 is None else c04
    d = c04[(c04["nr_turno"] == 1) & (c04["ds_grau_escolaridade"].isin(ORDEM_ESCOLARIDADE))]
    m = d.pivot(index="ds_grau_escolaridade", columns="ano", values="taxa_abstencao").reindex(ORDEM_ESCOLARIDADE)
    titulo = titulo_escolaridade(m)
    sub = ("Taxa de abstenção do 1º turno por grau de escolaridade (abstenções ÷ aptos do grau). A cor vai do grau mais "
           "baixo (azul-claro) ao mais alto (azul-escuro); o analfabeto vota por opção, não por obrigação. "
           "Fora: eleitores sem escolaridade informada.")
    fig = _fig(11, 6.9)
    topo = _moldura(fig, titulo, sub)
    base = _rodape_p2(fig, FONTE_GOLD + " Consulta C4.")
    fundo = _fundo(fig, base, 1.0)
    ax = fig.add_axes([0.08, fundo, 0.62, topo - fundo - 0.03])
    _eixos_limpos(ax, "y")
    cores = [mcolors.to_hex(CMAP_SEQ(0.3 + 0.7 * k / (len(m) - 1))) for k in range(len(m))]
    anos = list(m.columns)
    for (grau, linha), cor in zip(m.iterrows(), cores):
        destaque = grau in ("ANALFABETO", "SUPERIOR COMPLETO")
        ax.plot(anos, linha.values, color=cor, lw=3 if destaque else 2, marker="o", ms=6 if destaque else 5,
                markeredgecolor=SUPERFICIE, zorder=3 if destaque else 2)
    nomes = {g: g.capitalize().replace("Lê e escreve", "Lê e escreve") for g in m.index}
    _rotulo_fim(ax, anos[-1] + 0.1, {nomes[g]: float(m.loc[g].iloc[-1]) for g in m.index}, 0.026)
    ax.set_xticks(anos)
    ax.set_xticklabels([_rotulo_ano(a) for a in anos])
    ax.set_xlim(anos[0] - 1, anos[-1] + 0.5)  # os rótulos ficam à direita, fora da área dos dados
    ax.yaxis.set_major_locator(MultipleLocator(0.1))
    ax.yaxis.set_major_formatter(_fmt_pct(0))
    ax.set_ylim(0.05, 0.57)
    ax.set_ylabel("Taxa de abstenção, 1º turno (% dos aptos)", fontsize=9, color=TINTA_2)
    ax.set_xlabel("Eleição", fontsize=9, color=TINTA_2)
    return _salvar(fig, "p2_04_escolaridade_eleicao", titulo, pasta)


# ---------------------------------------------------------------------------------------------
# Análise 5: dispersão da taxa × PIB per capita e população, 2012 × 2024
# ---------------------------------------------------------------------------------------------

def _spearman(df: pd.DataFrame, x: str, y: str = "taxa_abstencao") -> float:
    return float(df[[x, y]].dropna().corr(method="spearman").iloc[0, 1])


def _taxa_por_decil(df: pd.DataFrame, x: str, n: int = 10) -> pd.DataFrame:
    """Taxa de cada decil de `x` (municípios agrupados): Σ abstenção ÷ Σ aptos do decil, nunca a média das taxas."""
    d = df.dropna(subset=[x]).copy()
    d["decil"] = pd.qcut(d[x].rank(method="first"), n, labels=False)
    g = d.groupby("decil").agg(x=(x, "median"), aptos=("qt_aptos", "sum"), abst=("qt_abstencao", "sum"))
    g["taxa"] = g["abst"] / g["aptos"]
    return g.reset_index()


def _forca(r: float) -> str:
    """Rótulo qualitativo da correlação de Spearman: fraca (< 0,3), moderada (< 0,6) ou forte."""
    return "fraca" if abs(r) < 0.3 else ("moderada" if abs(r) < 0.6 else "forte")


def titulo_dispersao(mun: pd.DataFrame, ano_ini: int, ano_fim: int) -> str:
    """Título da dispersão: Spearman da taxa com a população e com o PIB per capita nos dois anos."""
    p = {a: _spearman(mun[mun["ano"] == a], "populacao") for a in (ano_ini, ano_fim)}
    r = {a: _spearman(mun[mun["ano"] == a], "pib_per_capita") for a in (ano_ini, ano_fim)}
    mp = np.mean(list(p.values()))
    mr = np.mean(list(r.values()))
    sinal_muda = (r[ano_ini] < 0) != (r[ano_fim] < 0)
    return (f"Quanto maior o município, maior a abstenção: relação {_forca(mp)} com a população (Spearman {_num(p[ano_ini], 2)} em "
            f"{ano_ini} e {_num(p[ano_fim], 2)} em {ano_fim}); com o PIB per capita é {_forca(mr)}"
            f"{' e mudou de sinal' if sinal_muda else ''} ({_num(r[ano_ini], 2)} e {_num(r[ano_fim], 2)})")


def fig_p2_05_dispersao_pib_populacao(mun: pd.DataFrame | None = None, pasta: Path | None = None) -> Path:
    mun = _agg_municipio() if mun is None else mun
    m1 = mun[(mun["nr_turno"] == 1) & (~mun["exterior"])]
    anos = (2012, 2024)
    titulo = titulo_dispersao(m1, *anos)
    sub = ("Cada ponto é um município (1º turno). A linha laranja é a taxa de cada décimo de municípios, em ordem "
           "crescente do eixo x: Σ abstenções ÷ Σ aptos do décimo. ρ = correlação de Spearman entre os municípios.")
    fig = _fig(12, 9.2)
    topo = _moldura(fig, titulo, sub)
    base = _rodape_p2(fig, FONTE_GOLD + " Cada painel usa os municípios com a variável do eixo x conhecida pelo IBGE; "
                           "o Spearman é calculado sobre eles. Eixos x em escala log.")
    colunas = [("pib_per_capita", "PIB per capita (R$ por habitante, escala log)"),
               ("populacao", "População do município (habitantes, escala log)")]
    area_h = (topo - base - 0.03) / 2
    for i, ano in enumerate(anos):
        d = m1[m1["ano"] == ano]
        for k, (col, rotulo) in enumerate(colunas):
            ax = fig.add_axes([0.08 + k * 0.48, topo - (i + 1) * area_h + 0.05, 0.40, area_h - 0.09])
            _eixos_limpos(ax, "y")
            dd = d.dropna(subset=[col, "taxa_abstencao"])
            dd = dd[dd[col] > 0]
            ax.scatter(dd[col], dd["taxa_abstencao"], s=5, color=AZUL, alpha=0.22, linewidths=0, zorder=2)
            dec = _taxa_por_decil(dd, col)
            ax.plot(dec["x"], dec["taxa"], color=LARANJA, lw=2.4, marker="o", ms=5, markeredgecolor=SUPERFICIE,
                    zorder=4)
            ax.set_xscale("log")
            ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: _inteiro(v)))
            ax.yaxis.set_major_formatter(_fmt_pct(0))
            ax.set_ylim(0, 0.5)
            ax.set_title(f"{ano} · ρ = {_num(_spearman(dd, col), 2)} · {len(dd):_}".replace("_", ".") + " municípios",
                         fontsize=10, color=TINTA, loc="left")
            if k == 0:
                ax.set_ylabel("Taxa de abstenção, 1º turno (% dos aptos)", fontsize=8.5, color=TINTA_2)
            if i == 1:
                ax.set_xlabel(rotulo, fontsize=9, color=TINTA_2)
    return _salvar(fig, "p2_05_dispersao_pib_populacao", titulo, pasta)


# ---------------------------------------------------------------------------------------------
# Análise 6: ranking e taxa móvel das UFs (bump chart)
# ---------------------------------------------------------------------------------------------

def ranking_movel(uf: pd.DataFrame, janela: int = 3) -> pd.DataFrame:
    """Taxa móvel e posição (1 = maior abstenção) de cada UF em cada janela. O DF não vota nas municipais e
    fica de fora, porque a janela dele não seria comparável."""
    uf1 = _uf_t1(uf)
    sem_df = uf1.groupby("sg_uf")["ano"].nunique()
    uf1 = uf1[uf1["sg_uf"].isin(sem_df[sem_df == uf1["ano"].nunique()].index)]
    mm = taxa_movel_uf(uf1, janela).dropna(subset=["taxa_movel"])
    mm["posicao"] = mm.groupby("ano")["taxa_movel"].rank(ascending=False, method="min").astype(int)
    return mm


def titulo_ranking(r: pd.DataFrame) -> str:
    """Título do bump chart: quem mais subiu e quem mais caiu no ranking entre a primeira e a última janela."""
    p = r.pivot(index="sg_uf", columns="ano", values="posicao")
    d = (p.iloc[:, 0] - p.iloc[:, -1])  # positivo = subiu para perto do 1º lugar (mais abstenção)
    sobe, desce = d.idxmax(), d.idxmin()
    a0, a1 = p.columns[0], p.columns[-1]
    return (f"{sobe} subiu {int(d[sobe])} posições no ranking de abstenção entre as janelas até {a0} e {a1} "
            f"(do {int(p.loc[sobe, a0])}º ao {int(p.loc[sobe, a1])}º lugar), e {desce} caiu {int(-d[desce])} "
            f"(do {int(p.loc[desce, a0])}º ao {int(p.loc[desce, a1])}º)")


def fig_p2_06_ranking_ufs(uf: pd.DataFrame | None = None, pasta: Path | None = None) -> Path:
    uf = _agg_uf() if uf is None else uf
    r = ranking_movel(uf)
    p = r.pivot(index="sg_uf", columns="ano", values="posicao")
    taxa = r.pivot(index="sg_uf", columns="ano", values="taxa_movel")
    titulo = titulo_ranking(r)
    anos = list(p.columns)
    d = p.iloc[:, 0] - p.iloc[:, -1]
    n_dest = min(3, max(1, len(p) // 4))
    sobem = list(d.sort_values(ascending=False).index[:n_dest])
    descem = list(d.sort_values().index[:n_dest])
    sub = ("Posição de cada UF pela taxa móvel de abstenção: Σ abstenções ÷ Σ aptos das três últimas eleições, 1º "
           "turno (1º lugar = maior abstenção). Laranja: as que mais subiram; azul: as que mais caíram; cinza: as demais.")
    fig = _fig(11.5, 9.8)
    topo = _moldura(fig, titulo, sub)
    base = _rodape_p2(fig, FONTE_GOLD + " Sem o DF, que não vota nas eleições municipais. Cada janela soma três "
                           "eleições (as de 2012–2016 são duas municipais e uma geral; as de 2014–2018, duas gerais e uma municipal).")
    fundo = _fundo(fig, base, 0.5)
    ax = fig.add_axes([0.10, fundo, 0.80, topo - fundo - 0.06])
    ax.set_facecolor(SUPERFICIE)
    for lado in ax.spines.values():
        lado.set_visible(False)
    xs = list(range(len(anos)))
    for sg in p.index:  # contexto primeiro, destaque por cima
        if sg in sobem or sg in descem:
            continue
        ax.plot(xs, p.loc[sg].values, color=CINZA_SERIE, lw=1.6, marker="o", ms=5, markeredgecolor=SUPERFICIE, zorder=2)
    for grupo, cor in [(sobem, LARANJA), (descem, AZUL)]:
        for sg in grupo:
            ax.plot(xs, p.loc[sg].values, color=cor, lw=3, marker="o", ms=13, markeredgecolor=SUPERFICIE, zorder=4)
    for i, ano in enumerate(anos):
        for sg in p.index:
            dest = sg in sobem or sg in descem
            ax.text(i, p.loc[sg, ano], str(int(p.loc[sg, ano])) if dest else "", ha="center", va="center", fontsize=7.5,
                    color="#ffffff", fontweight="bold", zorder=5)
    for sg in p.index:
        dest = sg in sobem or sg in descem
        cor = TINTA if dest else TINTA_3
        peso = "bold" if dest else "normal"
        ax.text(-0.18, p.loc[sg, anos[0]], f"{sg}  {_pct(taxa.loc[sg, anos[0]])}", ha="right", va="center", fontsize=8.5,
                color=cor, fontweight=peso)
        ax.text(len(anos) - 1 + 0.18, p.loc[sg, anos[-1]], f"{_pct(taxa.loc[sg, anos[-1]])}  {sg}", ha="left",
                va="center", fontsize=8.5, color=cor, fontweight=peso)
    ax.set_ylim(len(p) + 0.8, 0.2)
    ax.set_xlim(-0.9, len(anos) - 1 + 0.9)
    ax.set_yticks([1, 5, 10, 15, 20, len(p)])
    ax.set_yticklabels([f"{k}º" for k in [1, 5, 10, 15, 20, len(p)]], fontsize=8.5, color=TINTA_3)
    ax.tick_params(length=0)
    ax.set_xticks(xs)
    ax.set_xticklabels([f"{a - 4}–{a}" for a in anos], fontsize=9.5, color=TINTA_2)
    ax.xaxis.tick_top()
    ax.set_ylabel("Posição no ranking (1º = maior abstenção)", fontsize=9, color=TINTA_2)
    ax.set_xlabel("Janela de três eleições (ano da primeira e da última)", fontsize=9, color=TINTA_2)
    ax.xaxis.set_label_position("top")
    return _salvar(fig, "p2_06_ranking_ufs", titulo, pasta)


# ---------------------------------------------------------------------------------------------
# Desempenho (benchmarks/resultados.csv)
# ---------------------------------------------------------------------------------------------

NOTA_QUENTE = ("Mediana das 5 execuções quentes (a fria fica de fora); barras = intervalo interquartil. ")


def _res(res: pd.DataFrame | None) -> pd.DataFrame:
    return carregar_resultados(RESULTADOS_CSV if res is None else res)


def _aviso_pandas(e1: pd.DataFrame) -> str:
    """Texto do limite de memória do pandas a partir da observação gravada ('RAM disponível N MB; limite de RSS M MB')."""
    obs = " ".join(e1.loc[e1["falha"], "observacao"].astype(str).head(1))
    m = re.search(r"RAM dispon[ií]vel (\d+) MB; limite de RSS (\d+) MB", obs)
    if not m:
        return "neste host"
    return f"neste host, com cerca de {_num(int(m.group(1)) / 1000, 1)} GB de RAM livre (teto de {_num(int(m.group(2)) / 1000, 1)} GB)"


def titulo_e1(m: pd.DataFrame, onde_falhou: str) -> str:
    """Título do E1: tempos com 100% dos dados e quem não terminou."""
    t = m[m["fracao"] == 1.0].set_index("tecnologia")
    return (f"Com 100% dos dados o DuckDB levou {_num(t.loc['duckdb', 'mediana'], 0)} s e o Spark {_num(t.loc['spark_local', 'mediana'], 0)}"
            f" a {_num(t.loc['spark_cluster', 'mediana'], 0)} s; o pandas ficou sem memória {onde_falhou}")


def fig_p2_perf_01_tempo_por_fracao(res: pd.DataFrame | None = None, pasta: Path | None = None) -> Path:
    d = _res(res)
    e1 = d[d["experimento"] == "E1"]
    m = resumo_quente(e1, ["tecnologia", "fracao"])
    titulo = titulo_e1(m, _aviso_pandas(e1))
    sub = ("Carga de referência: ler o CSV da Bronze, filtrar o 1º turno, somar por ano × UF × faixa etária e gravar em "
           "Parquet. O DuckDB usa todos os núcleos do host; o Spark usa 4 núcleos; o pandas, um.")
    fig = _fig(10.8, 7.1)
    topo = _moldura(fig, titulo, sub)
    base = _rodape_p2(fig, "Fonte: benchmarks/resultados.csv, E1. " + NOTA_QUENTE + "A falha do pandas vale só para este host "
                           f"({_aviso_pandas(e1)}) e não é um limite do pandas em máquinas maiores. Host: Ryzen 5 5600H, "
                           "15 GB (pandas e DuckDB); Spark em contêiner Docker (6 vCPU, 10 GB). Os tempos de tecnologias "
                           "diferentes rodaram em ambientes diferentes.")
    fundo = _fundo(fig, base, 0.8)
    ax = fig.add_axes([0.09, fundo, 0.86, topo - fundo - 0.03])
    _eixos_limpos(ax, "y")
    ax.grid(axis="x", color=GRADE, linewidth=1, zorder=0)
    ordem = ["pandas", "spark_local", "spark_cluster", "duckdb"]
    for tec in ordem:
        g = m[m["tecnologia"] == tec].sort_values("fracao")
        ok = g[g["n"] > 0]
        err = [(ok["mediana"] - ok["q25"]).clip(lower=0), (ok["q75"] - ok["mediana"]).clip(lower=0)]
        ax.errorbar(ok["fracao"], ok["mediana"], yerr=err, color=COR_TEC[tec], lw=2.4, marker="o", ms=7,
                    markeredgecolor=SUPERFICIE, capsize=3, ls="--" if tec == "spark_local" else "-", zorder=3)
        ultimo = ok.iloc[-1]
        desloca = {"spark_cluster": 8, "spark_local": -8}.get(tec, 0)  # os dois Spark ficam a 3 s um do outro
        ax.annotate(f"{NOME_TEC[tec]}, {_num(ultimo['mediana'], 0)} s", (ultimo["fracao"], ultimo["mediana"]),
                    xytext=(9, desloca), textcoords="offset points", va="center", fontsize=9, color=TINTA)
    falhas = m[(m["falhas"] > 0) & (m["n"] == 0)]
    for _, f in falhas.iterrows():
        topo_y = 140
        ax.scatter([f["fracao"]], [topo_y], marker="X", s=130, color=VERMELHO, edgecolor=SUPERFICIE, zorder=5)
        ax.annotate("pandas: falta de memória\n(sem medida)", (f["fracao"], topo_y), xytext=(-12, -4),
                    textcoords="offset points", ha="right", va="top", fontsize=9, color=TINTA)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xticks([0.1, 0.25, 0.5, 1.0])
    ax.set_xticklabels(["10%", "25%", "50%", "100%"])
    ax.minorticks_off()
    ax.set_yticks([2, 5, 10, 20, 50, 100])
    ax.set_yticklabels(["2", "5", "10", "20", "50", "100"])
    ax.set_ylim(2, 170)
    ax.set_xlim(0.085, 1.9)
    ax.set_xlabel("Fração dos dados da Bronze (escala log; 100% = 13,5 GB de CSV)", fontsize=9, color=TINTA_2)
    ax.set_ylabel("Tempo (s, escala log)", fontsize=9, color=TINTA_2)
    return _salvar(fig, "p2_perf_01_tempo_por_fracao", titulo, pasta)


def titulo_e3(sp: pd.DataFrame) -> str:
    """Título do E3: speedup com o maior número de executores contra o ideal."""
    u = sp.iloc[-1]
    return (f"Com {int(u['executores'])} executores o Spark ficou {_num(u['speedup'], 1)} vezes mais rápido, abaixo do ideal "
            f"de {int(u['executores'])} (eficiência de {_pct(u['eficiencia'], 0)})")


def fig_p2_perf_02_speedup(res: pd.DataFrame | None = None, pasta: Path | None = None) -> Path:
    d = _res(res)
    e3 = d[d["experimento"] == "E3"]
    sp = speedup_por_executores(e3)
    titulo = titulo_e3(sp)
    sub = ("Carga de referência do E1 sobre 25% dos dados da Bronze, Spark no YARN com 1 núcleo por executor. "
           "Speedup = tempo com 1 executor ÷ tempo com n; cada n usa uma sessão nova.")
    fig = _fig(11.4, 6.3)
    topo = _moldura(fig, titulo, sub)
    base = _rodape_p2(fig, "Fonte: benchmarks/resultados.csv, E3. " + NOTA_QUENTE + "Ambiente: Spark 3.5.5 no YARN, "
                           "executores de 1 núcleo e 1 GB, contêiner Docker (6 vCPU, 10 GB). Faixa do speedup: quartis do tempo com n.")
    fundo = _fundo(fig, base, 0.85)
    ax1 = fig.add_axes([0.07, fundo, 0.38, topo - fundo - 0.07])
    ax2 = fig.add_axes([0.57, fundo, 0.38, topo - fundo - 0.07])
    for ax in (ax1, ax2):
        _eixos_limpos(ax, "y")
    ex = sp["executores"].astype(int)
    ax1.bar(ex, sp["mediana"], width=0.6, color=AZUL, zorder=3,
            yerr=[(sp["mediana"] - sp["q25"]).clip(lower=0), (sp["q75"] - sp["mediana"]).clip(lower=0)],
            error_kw={"ecolor": TINTA_2, "capsize": 4, "lw": 1.2})
    for x, y, q in zip(ex, sp["mediana"], sp["q75"]):
        ax1.text(x, q + sp["q75"].max() * 0.03, f"{_num(y, 0)} s", ha="center", fontsize=9.5, color=TINTA)
    ax1.set_xticks(ex)
    ax1.set_ylim(0, sp["q75"].max() * 1.18)
    ax1.set_xlabel("Executores Spark (1 núcleo cada)", fontsize=9, color=TINTA_2)
    ax1.set_ylabel("Tempo (s)", fontsize=9, color=TINTA_2)
    ax1.set_title("Tempo da carga", fontsize=10, color=TINTA, loc="left")
    ax2.plot(ex, ex, color=TINTA_3, ls=":", lw=2, label="Ideal (speedup = executores)", zorder=2)
    yerr = [(sp["speedup"] - sp["speedup_min"]).clip(lower=0), (sp["speedup_max"] - sp["speedup"]).clip(lower=0)]
    ax2.errorbar(ex, sp["speedup"], yerr=yerr, color=AZUL, lw=2.6, marker="o", ms=8, markeredgecolor=SUPERFICIE,
                 capsize=3, label="Medido", zorder=4)
    for x, y, e in zip(ex, sp["speedup"], sp["eficiencia"]):
        ax2.annotate(f"{_num(y, 1)}×  ({_pct(e, 0)})", (x, y), xytext=(8, -14), textcoords="offset points",
                     fontsize=9, color=TINTA)
    ax2.set_xticks(ex)
    ax2.set_xlim(0.7, ex.max() + 0.5)
    ax2.set_ylim(0.5, ex.max() + 0.6)
    ax2.set_xlabel("Executores Spark (1 núcleo cada)", fontsize=9, color=TINTA_2)
    ax2.set_ylabel("Speedup (tempo com 1 executor ÷ tempo com n)", fontsize=9, color=TINTA_2)
    ax2.set_title("Speedup e eficiência (entre parênteses)", fontsize=10, color=TINTA, loc="left")
    ax2.legend(loc="upper left", frameon=False, fontsize=9, labelcolor=TINTA_2)
    return _salvar(fig, "p2_perf_02_speedup", titulo, pasta)


def titulo_e4(tam: pd.Series, leitura: pd.Series) -> str:
    """Título do E4: razão de tamanho e de tempo de leitura entre o CSV e o Parquet zstd."""
    return (f"O Parquet com zstd ocupa {_num(tam['csv'] / tam['parquet_zstd'], 0)} vezes menos espaço que o CSV "
            f"({_inteiro(tam['parquet_zstd'])} MB contra {_inteiro(tam['csv'])} MB) e é lido "
            f"{_num(leitura['csv'] / leitura['parquet_zstd'], 0)} vezes mais rápido")


def fig_p2_perf_03_tamanho_formato(res: pd.DataFrame | None = None, pasta: Path | None = None) -> Path:
    d = _res(res)
    e4 = d[d["experimento"] == "E4"]
    ordem = ["csv", "parquet_snappy", "parquet_zstd"]
    nomes = {"csv": "CSV", "parquet_snappy": "Parquet\nsnappy", "parquet_zstd": "Parquet\nzstd"}
    tam = e4.groupby("formato")["tamanho_mb"].first().reindex(ordem)
    mq = resumo_quente(e4, ["formato", "consulta"])
    leit = mq[mq["consulta"] == "leitura_agregada"].set_index("formato").reindex(ordem)
    escr = mq[mq["consulta"] == "escrita"].set_index("formato").reindex(ordem)
    titulo = titulo_e4(tam, leit["mediana"])
    sub = ("Tabela fato_comparecimento (43,4 milhões de linhas) gravada no HDFS em cada formato. Leitura = somar aptos "
           "e abstenção por ano sobre o arquivo gravado.")
    fig = _fig(12.4, 6.4)
    topo = _moldura(fig, titulo, sub)
    base = _rodape_p2(fig, "Fonte: benchmarks/resultados.csv, E4. " + NOTA_QUENTE + "Tamanho em disco de uma réplica. "
                           "Spark no YARN (4 executores), contêiner Docker (6 vCPU, 10 GB).")
    fundo = _fundo(fig, base, 1.0)
    altura = topo - fundo - 0.07
    axs = [fig.add_axes([0.07 + k * 0.325, fundo, 0.25, altura]) for k in range(3)]
    for ax in axs:
        _eixos_limpos(ax, "y")
    cores = [LARANJA, AZUL, AZUL]
    x = np.arange(3)
    axs[0].bar(x, tam.values, width=0.6, color=cores, zorder=3)
    for xi, v in zip(x, tam.values):
        axs[0].text(xi, v + tam.max() * 0.02, f"{_inteiro(v)} MB", ha="center", fontsize=9.5, color=TINTA)
    axs[0].yaxis.set_major_formatter(FuncFormatter(lambda v, _: _inteiro(v)))
    axs[0].set_ylim(0, tam.max() * 1.15)
    axs[0].set_ylabel("Tamanho em disco (MB)", fontsize=9, color=TINTA_2)
    axs[0].set_title("Tamanho em disco", fontsize=10, color=TINTA, loc="left")
    for ax, tab, rot, tit in [(axs[1], escr, "Tempo de escrita (s)", "Escrever a tabela"),
                              (axs[2], leit, "Tempo de leitura com agregação (s)", "Ler e agregar")]:
        err = [(tab["mediana"] - tab["q25"]).clip(lower=0), (tab["q75"] - tab["mediana"]).clip(lower=0)]
        ax.bar(x, tab["mediana"], width=0.6, color=cores, zorder=3, yerr=err,
               error_kw={"ecolor": TINTA_2, "capsize": 4, "lw": 1.2})
        for xi, v, q in zip(x, tab["mediana"], tab["q75"]):
            ax.text(xi, q + tab["q75"].max() * 0.03, f"{_num(v, 1)} s", ha="center", fontsize=9.5, color=TINTA)
        ax.yaxis.set_major_formatter(_fmt_num(0))
        ax.yaxis.set_major_locator(MultipleLocator(5))
        ax.set_ylim(0, tab["q75"].max() * 1.2)
        ax.set_ylabel(rot, fontsize=9, color=TINTA_2)
        ax.set_title(tit, fontsize=10, color=TINTA, loc="left")
    for ax in axs:
        ax.set_xticks(x)
        ax.set_xticklabels([nomes[f] for f in ordem], fontsize=9)
        ax.set_xlabel("Formato de gravação", fontsize=9, color=TINTA_2)
    return _salvar(fig, "p2_perf_03_tamanho_formato", titulo, pasta)


def titulo_e6(m: pd.DataFrame) -> str:
    """Título do E6: tempo da mesma consulta em cada camada e a razão Silver ÷ agregada."""
    t = m.set_index("formato")["mediana"]
    return (f"A mesma consulta levou {_num(t['silver'], 1)} s na Silver, {_num(t['gold'], 1)} s na Gold e "
            f"{_num(t['agregada'], 2)} s na tabela agregada, {_num(t['silver'] / t['agregada'], 0)} vezes mais rápida que a Silver")


def fig_p2_perf_04_camadas(res: pd.DataFrame | None = None, pasta: Path | None = None) -> Path:
    d = _res(res)
    e6 = d[d["experimento"] == "E6"]
    ordem = ["silver", "gold", "agregada"]
    nomes = {"silver": "Silver\n(dado largo)", "gold": "Gold\n(fato com junções)", "agregada": "Agregada\n(355 linhas)"}
    m = resumo_quente(e6, ["formato"]).set_index("formato").reindex(ordem).reset_index()
    tam = e6.groupby("formato")["tamanho_mb"].first().reindex(ordem)
    titulo = titulo_e6(m)
    sub = ("Pergunta: taxa de abstenção por UF e ano no 1º turno, em Spark SQL no YARN. As três camadas dão os mesmos "
           "totais (conferido antes de medir). Abaixo de cada barra, o tamanho da fonte lida.")
    fig = _fig(10.6, 6.6)
    topo = _moldura(fig, titulo, sub)
    base = _rodape_p2(fig, "Fonte: benchmarks/resultados.csv, E6. " + NOTA_QUENTE + "Spark 3.5.5 no YARN com 4 "
                           "executores, contêiner Docker (6 vCPU, 10 GB). O tempo mínimo inclui o custo fixo de agendar o job Spark.")
    fundo = _fundo(fig, base, 1.25)
    ax = fig.add_axes([0.09, fundo, 0.86, topo - fundo - 0.03])
    _eixos_limpos(ax, "y")
    x = np.arange(3)
    err = [(m["mediana"] - m["q25"]).clip(lower=0), (m["q75"] - m["mediana"]).clip(lower=0)]
    ax.bar(x, m["mediana"], width=0.55, color=[LARANJA, AZUL, AZUL_ESCURO], zorder=3, yerr=err,
           error_kw={"ecolor": TINTA_2, "capsize": 5, "lw": 1.2})
    for xi, v, q in zip(x, m["mediana"], m["q75"]):
        ax.text(xi, q + m["q75"].max() * 0.03, f"{_num(v, 2)} s", ha="center", fontsize=10.5, color=TINTA)
    ax.set_xticks(x)
    ax.set_xticklabels([f"{nomes[f]}\n{_num(tam[f], 2) if tam[f] < 1 else _inteiro(tam[f])} MB" for f in ordem],
                       fontsize=9.5)
    ax.set_ylim(0, m["q75"].max() * 1.18)
    ax.yaxis.set_major_formatter(_fmt_num(0))
    ax.set_ylabel("Tempo, mediana das execuções quentes (s)", fontsize=9, color=TINTA_2)
    ax.set_xlabel("Camada de origem (tamanho da fonte lida)", fontsize=9, color=TINTA_2)
    return _salvar(fig, "p2_perf_04_camadas", titulo, pasta)


def decompor_e10(e10: pd.DataFrame) -> pd.DataFrame:
    """Partes do tempo medido no cliente (E10) por tecnologia e consulta: servidor, rede e restante.
    O servidor vem de `tempo_servidor_ms` e a rede é uma ida e volta (`latencia_rede_ms`). O restante é o que sobra
    (serialização, transferência), nunca negativo; se servidor + rede passarem do total, as partes são reescaladas."""
    quentes = e10[~e10["fria"] & ~e10["falha"]]
    g = quentes.groupby(["tecnologia", "consulta"]).agg(total=("tempo", "median"), servidor=("tempo_servidor_ms", "median"),
                                                        rede=("latencia_rede_ms", "median")).reset_index()
    g["servidor"] /= 1000
    g["rede"] /= 1000
    soma = g["servidor"] + g["rede"]
    escala = np.where(soma > g["total"], g["total"] / soma, 1.0)
    g["servidor"] *= escala
    g["rede"] *= escala
    g["resto"] = (g["total"] - g["servidor"] - g["rede"]).clip(lower=0)
    return g


def titulo_nuvem(tot: pd.DataFrame, partes: pd.DataFrame) -> str:
    """Título do E9/E10: faixa do tempo de cada serviço e o peso do servidor e da rede."""
    p = partes.assign(f_srv=partes["servidor"] / partes["total"], f_rede=partes["rede"] / partes["total"])
    faixa = lambda t: f"{_num(tot[t].min(), 1)} a {_num(tot[t].max(), 1)} s"  # noqa: E731
    por = p.groupby("tecnologia")[["f_srv", "f_rede"]].median()
    return (f"Supabase: {faixa('supabase')}; MongoDB: {faixa('mongodb_atlas')}; Spark SQL: {faixa('spark_sql')}. A rede custa "
            f"cerca de {_num(partes['rede'].median() * 1000, 0)} ms e o servidor ocupa o resto: no máximo "
            f"{_pct(por.loc['supabase', 'f_srv'], 0)} do tempo no Supabase e {_pct(por.loc['mongodb_atlas', 'f_srv'], 0)} no MongoDB")


def fig_p2_perf_05_consultas_nuvem(res: pd.DataFrame | None = None, pasta: Path | None = None) -> Path:
    d = _res(res)
    e9 = resumo_quente(d[d["experimento"] == "E9"], ["tecnologia", "consulta"])
    ordem = [f"C{i}" for i in range(1, 11)]
    tot = e9.pivot(index="consulta", columns="tecnologia", values="mediana").reindex(ordem)
    partes = decompor_e10(d[d["experimento"] == "E10"])
    titulo = titulo_nuvem(tot, partes)
    sub = ("Em cima, o tempo total de cada consulta C1–C10 sobre o recorte de 434.717 linhas da fato (E9). Embaixo, a "
           "divisão do tempo medido no cliente em servidor, rede e resto, só nos serviços em nuvem (E10).")
    fig = _fig(13, 9.8)
    topo = _moldura(fig, titulo, sub)
    base = _rodape_p2(fig, "Fonte: benchmarks/resultados.csv, E9 e E10. " + NOTA_QUENTE + "Spark SQL roda no YARN, sem rede externa. "
                           "Supabase e Atlas: região sa-east-1, acessados pela internet. No E10 o tempo do cliente é o do comando de "
                           "explicação, e o do servidor no Supabase inclui a medição por nó do EXPLAIN ANALYZE, então a parte do "
                           "servidor é um teto. As consultas seletivas S1–S4 do E11 foram ajustadas ao planejador antes de medir.")
    fundo = _fundo(fig, base, 1.3)  # a legenda do painel de baixo fica entre o eixo e o rodapé
    altura = (topo - fundo - 0.09) / 2
    ax1 = fig.add_axes([0.07, fundo + altura + 0.06, 0.90, altura])
    ax2 = fig.add_axes([0.07, fundo, 0.90, altura])
    for ax in (ax1, ax2):
        _eixos_limpos(ax, "y")
    # Painel de cima: total por tecnologia, escala log
    tecs = ["spark_sql", "supabase", "mongodb_atlas"]
    larg = 0.26
    x = np.arange(len(ordem))
    for k, tec in enumerate(tecs):
        g = e9[e9["tecnologia"] == tec].set_index("consulta").reindex(ordem)
        err = [(g["mediana"] - g["q25"]).clip(lower=0), (g["q75"] - g["mediana"]).clip(lower=0)]
        ax1.bar(x + (k - 1) * larg, g["mediana"], width=larg * 0.92, color=COR_TEC[tec], zorder=3, yerr=err,
                error_kw={"ecolor": TINTA_2, "capsize": 2, "lw": 0.9}, label=NOME_TEC[tec])
    ax1.set_yscale("log")
    ax1.set_yticks([0.1, 0.2, 0.5, 1, 2, 5, 10])
    ax1.set_yticklabels(["0,1", "0,2", "0,5", "1", "2", "5", "10"])
    ax1.minorticks_off()
    ax1.set_ylim(0.06, 22)
    ax1.set_xticks(x)
    ax1.set_xticklabels(ordem)
    ax1.set_ylabel("Tempo total (s, escala log)", fontsize=9, color=TINTA_2)
    ax1.set_title("Tempo total por consulta, mediana das execuções quentes (E9)", fontsize=10, color=TINTA, loc="left")
    ax1.legend(loc="upper left", ncol=3, frameon=False, fontsize=9, labelcolor=TINTA_2)
    # Painel de baixo: partes do tempo (100%) em Supabase e Mongo
    larg2 = 0.38
    for k, tec in enumerate(["supabase", "mongodb_atlas"]):
        g = partes[partes["tecnologia"] == tec].set_index("consulta").reindex(ordem)
        xs = x + (k - 0.5) * larg2 * 1.05
        fundo = np.zeros(len(ordem))
        for col, hatch, alpha in [("servidor", None, 1.0), ("rede", "////", 1.0), ("resto", None, 0.28)]:
            v = (g[col] / g["total"]).values
            ax2.bar(xs, v, bottom=fundo, width=larg2, color=COR_TEC[tec], alpha=alpha if hatch is None else 1.0, zorder=3,
                    edgecolor=SUPERFICIE if hatch else "none", hatch=hatch, linewidth=0)
            fundo = fundo + v
    ax2.set_ylim(0, 1)
    ax2.yaxis.set_major_formatter(_fmt_pct(0))
    ax2.set_xticks(x)
    ax2.set_xticklabels(ordem)
    ax2.set_xlabel("Consulta (C1–C10)", fontsize=9, color=TINTA_2)
    ax2.set_ylabel("Parte do tempo no cliente (%)", fontsize=9, color=TINTA_2)
    ax2.set_title("Para onde vai o tempo: Supabase (esquerda de cada par) e MongoDB (direita), E10", fontsize=10,
                  color=TINTA, loc="left")
    leg = [Patch(facecolor=TINTA_2, label="Servidor"), Patch(facecolor="#ffffff", edgecolor=TINTA_2, hatch="////", label="Rede (uma ida e volta)"),
           Patch(facecolor=TINTA_2, alpha=0.28, label="Resto (serialização e transferência)")]
    ax2.legend(handles=leg + [Line2D([], [], color=AZUL, lw=6, label="Supabase"), Line2D([], [], color=LARANJA, lw=6, label="MongoDB Atlas")],
               loc="upper center", bbox_to_anchor=(0.5, -0.17), ncol=5, frameon=False, fontsize=9, labelcolor=TINTA_2)
    return _salvar(fig, "p2_perf_05_consultas_nuvem", titulo, pasta)


# ---------------------------------------------------------------------------------------------
# Execução
# ---------------------------------------------------------------------------------------------

FUNCOES = [fig_p2_01_serie_geral_municipal, fig_p2_02_mapa_uf_por_eleicao, fig_p2_03_calor_faixa_eleicao,
           fig_p2_04_escolaridade_eleicao, fig_p2_05_dispersao_pib_populacao, fig_p2_06_ranking_ufs,
           fig_p2_perf_01_tempo_por_fracao, fig_p2_perf_02_speedup, fig_p2_perf_03_tamanho_formato,
           fig_p2_perf_04_camadas, fig_p2_perf_05_consultas_nuvem]


def gerar_todas() -> list[Path]:
    return [fn() for fn in FUNCOES]


def main() -> None:
    for caminho in gerar_todas():
        print(f"{caminho.relative_to(RAIZ)}  |  {TITULOS[caminho.stem]}")


if __name__ == "__main__":
    main()

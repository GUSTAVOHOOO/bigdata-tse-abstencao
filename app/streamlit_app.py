"""Painel da abstenção eleitoral (TSE 2012–2024), lendo do Supabase ou do MongoDB Atlas.

Rodar no host:     .venv/Scripts/python.exe -m streamlit run app/streamlit_app.py
No Streamlit Cloud: arquivo principal `app/streamlit_app.py`; os segredos ficam em `st.secrets`
(`[supabase] url` e `[mongodb] uri`, `db`; veja `.streamlit/secrets.toml.example`).

A barra lateral escolhe a fonte e os filtros. Os filtros vão para a consulta, e não para o DataFrame depois.
Cada gráfico tem uma legenda com a fonte e o tempo da consulta.
"""
from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
if str(RAIZ) not in sys.path:  # `streamlit run app/streamlit_app.py` só põe a pasta app/ no caminho
    sys.path.insert(0, str(RAIZ))

import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from app import graficos_painel as gp  # noqa: E402
from app.consultas_painel import FAIXAS_POR_GRUPO  # noqa: E402
from app.fontes import Filtros, FonteMongo, FonteSupabase, Resultado  # noqa: E402

ANOS = [2012, 2014, 2016, 2018, 2020, 2022, 2024]
REGIOES = {
    "Norte": ["AC", "AM", "AP", "PA", "RO", "RR", "TO"],
    "Nordeste": ["AL", "BA", "CE", "MA", "PB", "PE", "PI", "RN", "SE"],
    "Centro-Oeste": ["DF", "GO", "MS", "MT"],
    "Sudeste": ["ES", "MG", "RJ", "SP"],
    "Sul": ["PR", "RS", "SC"],
}
FONTES = ["Supabase", "MongoDB"]
TTL_SEGUNDOS = 600

st.set_page_config(page_title="Abstenção eleitoral 2012–2024", page_icon="🗳️", layout="wide")


# --------------------------------------------------------------------------------------------------
# Conexões e consultas (com cache)
# --------------------------------------------------------------------------------------------------
@st.cache_resource(show_spinner=False)
def obter_fonte(nome: str):
    """Uma conexão por fonte, reaproveitada entre as consultas e as sessões. As credenciais vêm de `st.secrets`."""
    if nome == "Supabase":
        return FonteSupabase(st.secrets["supabase"]["url"])
    return FonteMongo(st.secrets["mongodb"]["uri"], st.secrets["mongodb"]["db"])


_local = threading.local()  # conta as consultas que de fato foram ao banco (as que vêm do cache não contam)


@st.cache_data(ttl=TTL_SEGUNDOS, show_spinner=False)
def consultar(fonte: str, consulta: str, anos: tuple, turno: int, regioes: tuple, ufs: tuple, faixas: tuple) -> Resultado:
    """Roda a consulta na fonte. A chave do cache é a fonte, a consulta e todos os filtros."""
    _local.idas = getattr(_local, "idas", 0) + 1
    filtros = Filtros(anos=anos, turno=turno, regioes=list(regioes), ufs=list(ufs), faixas=list(faixas))
    return obter_fonte(fonte).consultar(consulta, filtros)


def buscar(consulta: str, fonte: str, f: Filtros) -> tuple[Resultado | None, bool]:
    """Devolve o resultado e se ele veio do cache. Em caso de erro mostra um aviso simples (sem detalhes de conexão)."""
    antes = getattr(_local, "idas", 0)
    try:
        r = consultar(fonte, consulta, f.anos, f.turno, tuple(sorted(f.regioes)), tuple(sorted(f.ufs)), tuple(sorted(f.faixas)))
    except Exception as erro:  # noqa: BLE001 - o texto do erro pode trazer endereço do servidor, então só o tipo aparece
        st.error(f"Não foi possível consultar o {fonte} ({type(erro).__name__}). Tente de novo ou troque a fonte.")
        return None, False
    do_cache = getattr(_local, "idas", 0) == antes
    registro = st.session_state.setdefault("tempos", {})
    registro[(consulta, fonte)] = {"consulta": consulta, "fonte": fonte, "tempo (ms)": round(r.tempo_ms),
                                   "dados lidos": "amostra de 1%" if r.amostra else "base completa",
                                   "origem": "cache" if do_cache else "banco"}
    return r, do_cache


def legenda(r: Resultado, do_cache: bool) -> None:
    """A legenda de cada gráfico: `fonte · tempo_ms` (PDF, item 4)."""
    extra = " · do cache (tempo da consulta original)" if do_cache else ""
    estimativa = " · amostra de 1%: taxas estimadas, contagens só da amostra" if r.amostra else ""
    st.caption(f"{r.fonte} · {r.tempo_ms:,.0f} ms{extra}{estimativa}".replace(",", "."))


def aviso_amostra(r: Resultado) -> None:
    if r.amostra:
        st.caption("⚠️ Com este filtro (faixa etária, ou UF/região no perfil) os números vêm da amostra de 1% da base. "
                   "As **taxas** são estimativas e podem diferir da base completa em alguns décimos de ponto percentual. "
                   "As **contagens** (aptos e abstenções) são as da amostra, cerca de 1% do total: não são o total do eleitorado.")


def vazio(consulta_df: pd.DataFrame, texto: str = "Nenhuma eleição encontrada com esses filtros.") -> bool:
    if consulta_df.empty:
        st.info(f"{texto} Por exemplo, o DF só tem eleições gerais, e o 2º turno só existe onde houve segundo turno.")
        return True
    return False


# --------------------------------------------------------------------------------------------------
# Barra lateral
# --------------------------------------------------------------------------------------------------
def barra_lateral() -> tuple[str, Filtros, list[str]]:
    sb = st.sidebar
    sb.header("Fonte e filtros")
    fonte = sb.radio("Fonte de dados", FONTES, horizontal=True, help="As duas fontes devolvem os mesmos números.")
    anos = sb.select_slider("Período (eleições)", options=ANOS, value=(2012, 2024))
    turno = sb.radio("Turno", [1, 2], horizontal=True, help="Os aptos se repetem nos dois turnos, então o painel nunca soma turnos.")
    regioes = sb.multiselect("Região", list(REGIOES), placeholder="Todas")
    candidatas = [uf for r in (regioes or REGIOES) for uf in REGIOES[r]]
    ufs = sb.multiselect("UF", sorted(candidatas), placeholder="Todas")
    grupos = sb.multiselect("Faixa etária", list(FAIXAS_POR_GRUPO), placeholder="Todas",
                            help="Este filtro usa a amostra de 1% da base (as tabelas completas não têm faixa por UF).")
    faixas = [rotulo for g in grupos for rotulo in FAIXAS_POR_GRUPO[g]]
    sb.divider()
    sb.caption("Fonte dos dados: TSE (perfil do eleitorado) e IBGE. Painel da Etapa 2 do projeto de Big Data.")
    return fonte, Filtros(anos=tuple(anos), turno=turno, regioes=regioes, ufs=ufs, faixas=faixas), grupos


# --------------------------------------------------------------------------------------------------
# Abas
# --------------------------------------------------------------------------------------------------
def aba_visao_geral(fonte: str, f: Filtros) -> None:
    r, cache = buscar("indicadores", fonte, f)
    if r is None or vazio(r.df):
        return
    d = r.df.sort_values("ano")
    atual = d.iloc[-1]
    st.subheader(f"Eleição de {int(atual['ano'])}: {gp.NOME_TIPO.get(atual['tipo_eleicao'], atual['tipo_eleicao']).lower()}, {f.turno}º turno")
    c1, c2, c3, c4 = st.columns(4)
    sufixo = " na amostra de 1%" if r.amostra else ""
    ajuda = "Contagem da amostra de 1%, não é o total do eleitorado." if r.amostra else None
    c1.metric(f"Eleitores aptos{sufixo}", gp.inteiro(atual["qt_aptos"]), help=ajuda)
    c2.metric(f"Abstenções{sufixo}", gp.inteiro(atual["qt_abstencao"]), help=ajuda)
    c3.metric("Taxa de abstenção", gp.pct(atual["taxa_abstencao"], 2))
    if pd.notna(atual["variacao_pp"]):
        c4.metric(f"Variação sobre {int(atual['ano']) - 4}", gp.pp(atual["variacao_pp"]), delta=gp.pp(atual["variacao_pp"]),
                  delta_color="inverse", help="Compara com a eleição anterior do mesmo tipo (geral com geral, municipal com municipal). Subir é pior.")
    else:
        c4.metric(f"Variação sobre {int(atual['ano']) - 4}", "sem eleição anterior")
    legenda(r, cache)
    aviso_amostra(r)
    st.markdown("**Todas as eleições do período**")
    mostra = pd.DataFrame({
        "Ano": d["ano"], "Tipo": d["tipo_eleicao"].map(lambda t: gp.NOME_TIPO.get(t, t)),
        f"Aptos{sufixo}": d["qt_aptos"].map(gp.inteiro), f"Abstenções{sufixo}": d["qt_abstencao"].map(gp.inteiro),
        "Taxa de abstenção": d["taxa_abstencao"].map(lambda v: gp.pct(v, 2)),
        "Variação (p.p.)": d["variacao_pp"].map(lambda v: gp.num(v, 2, sinal=True) if pd.notna(v) else "—"),
    })
    st.dataframe(mostra, hide_index=True, width="stretch")
    legenda(r, cache)


def aba_analises(fonte: str, f: Filtros) -> None:
    # 1. série
    r, cache = buscar("serie", fonte, f)
    if r is None or vazio(r.df):
        return
    st.plotly_chart(gp.fig_serie(r.df, f.turno, r.amostra), width="stretch")
    legenda(r, cache)
    aviso_amostra(r)

    # 2. mapa e ranking das UFs, de um ano à escolha
    st.divider()
    rm, cache_m = buscar("mapa_uf", fonte, f)
    rr, cache_r = buscar("ranking_uf", fonte, f)
    if rm is not None and rr is not None and not vazio(rm.df):
        anos = sorted(rm.df["ano"].unique())
        ano = st.select_slider("Eleição do mapa e do ranking", options=anos, value=anos[-1])
        esq, dir_ = st.columns([3, 2])
        with esq:
            st.plotly_chart(gp.fig_mapa(rm.df[rm.df["ano"] == ano], int(ano), f.turno, rm.amostra), width="stretch")
            legenda(rm, cache_m)
        with dir_:
            st.plotly_chart(gp.fig_ranking(rr.df[rr.df["ano"] == ano], int(ano), f.turno, rr.amostra), width="stretch")
            legenda(rr, cache_r)
        aviso_amostra(rm)

    # 3. perfil
    st.divider()
    rp, cache_p = buscar("perfil", fonte, f)
    if rp is not None and not vazio(rp.df):
        st.plotly_chart(gp.fig_perfil(rp.df, f.turno, rp.amostra), width="stretch")
        legenda(rp, cache_p)
        aviso_amostra(rp)


@st.cache_data(ttl=TTL_SEGUNDOS, show_spinner=False)
def ler_resultados() -> tuple[pd.DataFrame, float]:
    t0 = time.perf_counter()
    d = gp.carregar_resultados()
    return d, (time.perf_counter() - t0) * 1000


def aba_desempenho() -> None:
    st.caption("Medições do projeto (`benchmarks/resultados.csv`): cada configuração rodou 1 vez fria e 5 vezes quente; "
               "os gráficos mostram a mediana das quentes.")
    res, ms = ler_resultados()
    for fig in (gp.fig_e9, gp.fig_e1, gp.fig_e3, gp.fig_e4):
        st.plotly_chart(fig(res), width="stretch")
        st.caption(f"benchmarks/resultados.csv · {ms:,.0f} ms (leitura do arquivo)".replace(",", "."))
    tempos = st.session_state.get("tempos")
    if tempos:
        st.markdown("**Tempo de cada consulta do painel nesta sessão**")
        st.dataframe(pd.DataFrame(list(tempos.values())), hide_index=True, width="stretch")
        st.caption("O tempo inclui a rede até a nuvem (cerca de 20 ms de ida e volta). “cache” mostra o tempo da consulta original.")


def main() -> None:
    st.title("Abstenção eleitoral no Brasil, 2012–2024")
    fonte, filtros, _ = barra_lateral()
    st.caption(f"Fonte selecionada: **{fonte}** · período {filtros.anos[0]}–{filtros.anos[1]} · {filtros.turno}º turno")
    t_geral, t_analises, t_desempenho = st.tabs(["Visão geral", "Análises", "Desempenho"])
    with t_geral:
        aba_visao_geral(fonte, filtros)
    with t_analises:
        aba_analises(fonte, filtros)
    with t_desempenho:
        aba_desempenho()


main()

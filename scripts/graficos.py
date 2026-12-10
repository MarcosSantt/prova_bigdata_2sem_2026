"""Gera os gráficos de docs/visualizacao.md a partir dos resultados reais.

Fonte dos dados: tabelas gold produzidas pelo Glue Job sobre o dataset em escala
(baixadas de s3://<bucket>/gold/ para aws-lab/resultados/gold/) e o
dashboard_dataset.csv do estágio viz sobre a amostra.

uso (matplotlib não faz parte do ambiente avaliado; é só para documentação):
    pip install matplotlib==3.8.4
    python scripts/graficos.py
"""
from __future__ import annotations

import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import matplotlib.ticker as mticker  # noqa: E402
import pandas as pd  # noqa: E402

RAIZ = Path(__file__).resolve().parents[1]
GOLD = RAIZ / "aws-lab" / "resultados" / "gold"
IMG = RAIZ / "docs" / "img"

AZUL = "#257de0"
TEXTO = "#191919"
TEXTO_SECUNDARIO = "#666666"
GRADE = "#e6e6e6"

plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 10,
        "text.color": TEXTO,
        "axes.labelcolor": TEXTO_SECUNDARIO,
        "axes.edgecolor": GRADE,
        "xtick.color": TEXTO_SECUNDARIO,
        "ytick.color": TEXTO_SECUNDARIO,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "figure.dpi": 150,
    }
)


def reais(valor: float, _pos: int | None = None) -> str:
    """Formata em milhões de reais (R$ 25,7 mi)."""
    return f"R$ {valor / 1e6:.1f} mi".replace(".", ",")


def mil(valor: float) -> str:
    """Formata em milhares de reais (R$ 1.120 mil)."""
    return "R$ " + f"{valor / 1e3:,.0f}".replace(",", ".") + " mil"


def titulo(ax: plt.Axes, principal: str, subtitulo: str) -> None:
    ax.set_title(principal, loc="left", fontsize=12, fontweight="bold", pad=22)
    ax.text(0, 1.02, subtitulo, transform=ax.transAxes, fontsize=9, color=TEXTO_SECUNDARIO)


def grafico_receita_por_categoria() -> None:
    df = pd.read_parquet(GOLD / "receita_por_categoria")
    df["revenue"] = df["revenue"].astype(float)
    df = df.sort_values("revenue")
    total = df["revenue"].sum()

    fig, ax = plt.subplots(figsize=(8, 3.6))
    barras = ax.barh(df["category"], df["revenue"], color=AZUL, height=0.6)
    for barra, receita in zip(barras, df["revenue"]):
        ax.text(
            barra.get_width() + total * 0.004, barra.get_y() + barra.get_height() / 2,
            f"{reais(receita)}  ({receita / total * 100:.1f}%)".replace(".", ",", 1),
            va="center", fontsize=9, color=TEXTO,
        )
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(reais))
    ax.set_xlim(0, df["revenue"].max() * 1.32)
    ax.grid(axis="x", color=GRADE, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(axis="y", length=0)
    titulo(ax, "Receita por categoria — dataset em escala",
           "Soma de price dos eventos purchase · 5 M eventos · gold receita_por_categoria")
    fig.tight_layout()
    fig.savefig(IMG / "receita_por_categoria_escala.png")
    plt.close(fig)


def grafico_funil() -> None:
    df = pd.read_parquet(GOLD / "funil_mensal")
    etapas = ["Visualização", "Carrinho", "Compra"]
    valores = [int(df["views"].sum()), int(df["carrinhos"].sum()), int(df["compras"].sum())]

    fig, ax = plt.subplots(figsize=(8, 3.0))
    barras = ax.barh(etapas[::-1], valores[::-1], color=AZUL, height=0.6)
    rotulos = [
        f"{valores[0]:,}".replace(",", "."),
        f"{valores[1]:,}".replace(",", ".")
        + f"  ({valores[1] / valores[0] * 100:.1f}% das visualizações)".replace(".", ","),
        f"{valores[2]:,}".replace(",", ".")
        + f"  ({valores[2] / valores[1] * 100:.1f}% dos carrinhos)".replace(".", ","),
    ][::-1]
    for barra, rotulo in zip(barras, rotulos):
        ax.text(barra.get_width() + valores[0] * 0.01, barra.get_y() + barra.get_height() / 2,
                rotulo, va="center", fontsize=9)
    ax.set_xlim(0, valores[0] * 1.55)
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _p: f"{v / 1e6:.1f} mi".replace(".", ",")))
    ax.grid(axis="x", color=GRADE, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(axis="y", length=0)
    titulo(ax, "Funil de conversão — dataset em escala",
           "Total de eventos por etapa, jan/2024 a jul/2033 · gold funil_mensal")
    fig.tight_layout()
    fig.savefig(IMG / "funil_conversao_escala.png")
    plt.close(fig)


def grafico_receita_mensal() -> None:
    df = pd.read_parquet(GOLD / "funil_mensal")
    df["receita"] = df["receita"].astype(float)
    df["data"] = pd.to_datetime(dict(year=df["ano"], month=df["mes"], day=1))
    df = df.sort_values("data")
    # O último mês (jul/2033) é parcial: o gerador termina no evento 5.000.000.
    completos = df.iloc[:-1]

    fig, ax = plt.subplots(figsize=(8, 3.4))
    ax.plot(completos["data"], completos["receita"], color=AZUL, linewidth=2)
    media = completos["receita"].mean()
    ax.axhline(media, color=TEXTO_SECUNDARIO, linewidth=1, linestyle="--")
    ax.annotate(
        f"média mensal: {mil(media)}", xy=(0.01, 0.97), xycoords="axes fraction",
        ha="left", va="top", fontsize=9, color=TEXTO_SECUNDARIO,
    )
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _p: mil(v)))
    ax.set_ylim(completos["receita"].min() * 0.95, completos["receita"].max() * 1.05)
    ax.grid(axis="y", color=GRADE, linewidth=0.8)
    ax.set_axisbelow(True)
    titulo(ax, "Receita mensal — dataset em escala",
           "Compras por mês · 114 meses completos (jul/2033 parcial fora) · eixo y não começa em zero")
    fig.tight_layout()
    fig.savefig(IMG / "receita_mensal_escala.png")
    plt.close(fig)


def grafico_participacao_amostra() -> None:
    caminho = RAIZ / "docs" / "resultados" / "amostra" / "dashboard_dataset.csv"
    with caminho.open(encoding="utf-8") as arquivo:
        linhas = list(csv.DictReader(arquivo))
    linhas.sort(key=lambda l: int(l["rank"]), reverse=True)
    categorias = [l["category"] for l in linhas]
    participacao = [float(l["pct_share"]) for l in linhas]

    fig, ax = plt.subplots(figsize=(8, 2.6))
    barras = ax.barh(categorias, participacao, color=AZUL, height=0.6)
    for barra, l in zip(barras, linhas):
        ax.text(barra.get_width() + 0.8, barra.get_y() + barra.get_height() / 2,
                f'{l["pct_share"].replace(".", ",")}%  (R$ {l["revenue"].replace(".", ",")})',
                va="center", fontsize=9)
    ax.set_xlim(0, 75)
    ax.xaxis.set_major_formatter(mticker.PercentFormatter(decimals=0))
    ax.grid(axis="x", color=GRADE, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(axis="y", length=0)
    titulo(ax, "Participação na receita — amostra (estágio viz)",
           "pct_share de dashboard_dataset.csv · 6 compras em 3 categorias")
    fig.tight_layout()
    fig.savefig(IMG / "participacao_amostra.png")
    plt.close(fig)


if __name__ == "__main__":
    IMG.mkdir(parents=True, exist_ok=True)
    grafico_receita_por_categoria()
    grafico_funil()
    grafico_receita_mensal()
    grafico_participacao_amostra()
    print("gráficos gravados em", IMG)

"""Estágio ``viz``: dataset do dashboard com participação percentual."""
from __future__ import annotations

from mercadofacil.saida import dinheiro, gravar_csv, ler_csv


def calcular(entrada: str) -> list[tuple[str, str, int, str]]:
    """Calcula ``pct_share = revenue / soma(revenue) × 100`` e ordena por ``rank``."""
    linhas = ler_csv(entrada)
    total = sum(float(l["revenue"]) for l in linhas)
    resultado = []
    for linha in sorted(linhas, key=lambda l: int(l["rank"])):
        receita = float(linha["revenue"])
        participacao = receita / total * 100 if total else 0.0
        resultado.append((linha["category"], dinheiro(receita), int(linha["rank"]), dinheiro(participacao)))
    return resultado


def executar(entrada: str, saida: str) -> list[tuple[str, str, int, str]]:
    """Grava ``dashboard_dataset.csv`` (``category,revenue,rank,pct_share``)."""
    resultado = calcular(entrada)
    gravar_csv(saida, ["category", "revenue", "rank", "pct_share"], resultado)
    return resultado

"""Estágio ``dw``: ranking das 5 categorias de maior receita."""
from __future__ import annotations

from decimal import Decimal

from mercadofacil.saida import gravar_csv, ler_csv

TOP_N = 5


def calcular(entrada: str, top_n: int = TOP_N) -> list[tuple[str, Decimal, int]]:
    """Ordena por receita decrescente (empate: categoria crescente) e ranqueia."""
    linhas = [(l["category"], Decimal(l["revenue"])) for l in ler_csv(entrada)]
    linhas.sort(key=lambda l: (-l[1], l[0]))
    return [(categoria, receita, rank) for rank, (categoria, receita) in enumerate(linhas[:top_n], start=1)]


def executar(entrada: str, saida: str) -> list[tuple[str, Decimal, int]]:
    """Grava ``top_categories.csv`` (``category,revenue,rank``)."""
    resultado = calcular(entrada)
    gravar_csv(saida, ["category", "revenue", "rank"], [(c, f"{r:.2f}", k) for c, r, k in resultado])
    return resultado

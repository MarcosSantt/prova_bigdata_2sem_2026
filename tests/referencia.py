"""Cálculos de referência em Python puro, independentes das implementações.

Servem de "gabarito próprio": cada estágio é comparado com uma conta direta,
escrita de forma diferente (sem Spark, sem MapReduce, sem a coleção NoSQL).
"""
from __future__ import annotations

import json
from collections import Counter, defaultdict
from pathlib import Path

import pandas as pd


def eventos(amostra: Path) -> list[dict]:
    return [json.loads(l) for l in (amostra / "events.jsonl").read_text(encoding="utf-8").splitlines() if l.strip()]


def wordcount(amostra: Path) -> list[tuple[str, int]]:
    contagem = Counter((amostra / "titles.txt").read_text(encoding="utf-8").split())
    return sorted(contagem.items(), key=lambda p: (-p[1], p[0]))


def event_counts(amostra: Path) -> list[tuple[str, int]]:
    return sorted(Counter(e["event_type"] for e in eventos(amostra)).items())


def catalogo(amostra: Path) -> dict[str, int]:
    produtos = json.loads((amostra / "products.json").read_text(encoding="utf-8"))
    return dict(sorted(Counter(p["category"] for p in produtos).items()))


def receita_por_usuario(amostra: Path) -> list[tuple[int, str]]:
    soma: dict[int, float] = defaultdict(float)
    for e in eventos(amostra):
        if e["event_type"] == "purchase":
            soma[int(e["user_id"])] += float(e["price"])
    return [(u, f"{v:.2f}") for u, v in sorted(soma.items())]


def receita_por_categoria(amostra: Path) -> list[tuple[str, str]]:
    ev = pd.read_parquet(amostra / "events.parquet")
    pr = pd.read_parquet(amostra / "products.parquet")
    juntos = ev[ev["event_type"] == "purchase"].merge(pr[["product_id", "category"]], on="product_id")
    soma = juntos.groupby("category")["price"].sum().sort_index()
    return [(c, f"{v:.2f}") for c, v in soma.items()]

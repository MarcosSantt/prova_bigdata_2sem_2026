"""Testes do job ETL (aws-lab/job) em modo local: regras da silver, quarentena e gold."""
from __future__ import annotations

import csv
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

from conftest import AMOSTRA, RAIZ, rodar

JOB = RAIZ / "aws-lab" / "job" / "etl_mercadofacil.py"

# Registros válidos + um inválido para cada regra da silver (dados de teste,
# escritos à mão; não fazem parte do dataset da prova).
EVENTOS = [
    '{"event_id": "e1", "user_id": 1, "product_id": 10, "event_type": "purchase", "price": 100.5, "ts": 1704067200}',
    '{"event_id": "e2", "user_id": 2, "product_id": 11, "event_type": "view", "price": 20.0, "ts": 1704067260}',
    '{"event_id": "e1", "user_id": 1, "product_id": 10, "event_type": "purchase", "price": 100.5, "ts": 1704067300}',
    '{"event_id": "e3", "user_id": 1, "product_id": 10, "event_type": "refund", "price": 10.0, "ts": 1704067320}',
    '{"event_id": "e4", "user_id": 1, "product_id": 10, "event_type": "view", "price": -5, "ts": 1704067380}',
    '{"event_id": "e5", "user_id": "abc", "product_id": 10, "event_type": "view", "price": 5, "ts": 1704067440}',
    '{"event_id": null, "user_id": 1, "product_id": 10, "event_type": "view", "price": 5, "ts": 1704067500}',
    '{"event_id": "e6", "user_id": 1, "product_id": 999, "event_type": "view", "price": 5, "ts": 1704067560}',
    '{"event_id": "e7", "user_id": 1, "product_id": 10, "event_type": "view", "price": 5}',
    '{isto nao e json',
    '{"event_id": "e8", "user_id": 3, "product_id": 11, "event_type": "purchase", "price": 30.25, "ts": 1706745600}',
]
PRODUTOS = [
    {"product_id": 10, "category": "livros", "brand": "acme", "price": 99.9, "title": "livro acme"},
    {"product_id": 11, "category": "moda", "brand": "globex", "price": 25.0, "title": "tenis globex"},
    {"product_id": 12, "category": "", "brand": "globex", "price": 25.0, "title": "sem categoria"},
    {"product_id": 13, "category": "casa", "brand": "acme", "price": 0, "title": "preco zero"},
]
REVIEWS = [
    '{"review_id": "r1", "product_id": 10, "rating": 5, "text": "otimo"}',
    '{"review_id": "r2", "product_id": 10, "rating": 9, "text": "nota invalida"}',
    '{"review_id": "r3", "product_id": 10, "rating": 3, "text": null}',
]


def rodar_job(entrada: Path, saida: Path) -> None:
    proc = subprocess.run(
        [sys.executable, str(JOB), "--entrada", str(entrada), "--saida", str(saida)],
        capture_output=True, text=True, timeout=600,
    )
    assert proc.returncode == 0, proc.stderr[-3000:]


def ler_quarentena(diretorio: Path) -> list[dict]:
    return [json.loads(l) for f in sorted(diretorio.glob("*.json")) for l in f.read_text().splitlines() if l]


@pytest.fixture(scope="module")
def lake_invalido(tmp_path_factory) -> Path:
    raw = tmp_path_factory.mktemp("raw")
    (raw / "events.jsonl").write_text("\n".join(EVENTOS) + "\n", encoding="utf-8")
    (raw / "products.json").write_text(json.dumps(PRODUTOS), encoding="utf-8")
    (raw / "reviews.jsonl").write_text("\n".join(REVIEWS) + "\n", encoding="utf-8")
    lake = tmp_path_factory.mktemp("lake")
    rodar_job(raw, lake)
    return lake


def test_quarentena_eventos_com_motivo(lake_invalido):
    motivos = sorted(r["motivo"] for r in ler_quarentena(lake_invalido / "quarentena" / "events"))
    assert motivos == sorted([
        "duplicado:event_id", "event_type_fora_do_dominio", "preco_invalido", "user_id_invalido",
        "event_id_nulo", "produto_inexistente", "ts_invalido", "json_invalido",
    ])
    assert all("registro_original" in r and "data_processamento" in r
               for r in ler_quarentena(lake_invalido / "quarentena" / "events"))


def test_silver_eventos_tipada_e_particionada(lake_invalido):
    silver = pd.read_parquet(lake_invalido / "silver" / "events")
    assert sorted(silver["event_id"]) == ["e1", "e2", "e8"]
    assert silver.loc[silver["event_id"] == "e1", "ts"].item() == 1704067200  # mantém o primeiro
    assert str(silver["price"].dtype) == "float64" and str(silver["user_id"].dtype) == "int64"
    assert sorted({p.name for p in (lake_invalido / "silver" / "events").glob("ano=*")}) == ["ano=2024"]


def test_quarentena_produtos_e_reviews(lake_invalido):
    produtos = sorted(r["motivo"] for r in ler_quarentena(lake_invalido / "quarentena" / "products"))
    assert produtos == ["category_nula", "preco_invalido"]
    reviews = sorted(r["motivo"] for r in ler_quarentena(lake_invalido / "quarentena" / "reviews"))
    assert reviews == ["rating_fora_da_escala", "texto_nulo"]


def test_gold_tabelas(lake_invalido):
    receita = pd.read_parquet(lake_invalido / "gold" / "receita_por_categoria").sort_values("category")
    assert [(c, f"{float(r):.2f}") for c, r in zip(receita["category"], receita["revenue"])] == [
        ("livros", "100.50"), ("moda", "30.25"),
    ]
    funil = pd.read_parquet(lake_invalido / "gold" / "funil_mensal").sort_values(["ano", "mes"])
    assert list(zip(funil["mes"], funil["views"], funil["compras"])) == [(1, 1, 1), (2, 0, 1)]


def test_gold_igual_ao_estagio_sql_na_amostra(tmp_path):
    raw = tmp_path / "raw"
    shutil.copytree(AMOSTRA, raw)
    rodar_job(raw, tmp_path / "lake")
    gold = pd.read_parquet(tmp_path / "lake" / "gold" / "receita_por_categoria").sort_values("category")
    assert rodar("sql", "--input", str(AMOSTRA), "--output", str(tmp_path / "sql.csv")).returncode == 0
    with (tmp_path / "sql.csv").open(encoding="utf-8") as arquivo:
        esperado = [(l["category"], l["revenue"]) for l in csv.DictReader(arquivo)]
    assert [(c, f"{float(r):.2f}") for c, r in zip(gold["category"], gold["revenue"])] == esperado

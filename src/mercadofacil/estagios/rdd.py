"""Estágio ``rdd``: receita por usuário com a API de RDD do Spark.

Usa somente transformações e ações do RDD (``textFile`` → ``map`` →
``filter`` → ``map`` → ``reduceByKey`` → ``sortByKey`` → ``collect``).
``reduceByKey`` combina as somas dentro de cada partição antes do shuffle.
"""
from __future__ import annotations

import json
from operator import add

from pyspark.sql import SparkSession

from mercadofacil.saida import dinheiro, gravar_csv
from mercadofacil.spark import obter_spark


def calcular(entrada: str, spark: SparkSession | None = None) -> list[tuple[int, float]]:
    """Devolve ``[(user_id, receita)]`` só de usuários com compra, por ``user_id``."""
    sc = (spark or obter_spark()).sparkContext
    eventos = sc.textFile(entrada).filter(lambda linha: linha.strip() != "").map(json.loads)  # transformação
    compras = eventos.filter(lambda e: e.get("event_type") == "purchase")  # transformação
    pares = compras.map(lambda e: (int(e["user_id"]), float(e["price"])))  # transformação
    receita = pares.reduceByKey(add).sortByKey(ascending=True)  # transformação com shuffle
    return receita.collect()  # ação


def executar(entrada: str, saida: str, spark: SparkSession | None = None) -> list[tuple[int, float]]:
    """Grava ``revenue_by_user.csv`` (``user_id,revenue``)."""
    resultado = calcular(entrada, spark)
    gravar_csv(saida, ["user_id", "revenue"], [(u, dinheiro(r)) for u, r in resultado])
    return resultado

"""Estágio ``sql``: receita por categoria com Spark SQL e DataFrames."""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from mercadofacil.saida import dinheiro, gravar_csv
from mercadofacil.spark import obter_spark

CONSULTA_RECEITA_POR_CATEGORIA = """
SELECT p.category   AS category,
       SUM(e.price) AS revenue
FROM events e
JOIN products p
  ON e.product_id = p.product_id
WHERE e.event_type = 'purchase'
GROUP BY p.category
ORDER BY p.category
"""


def calcular(entrada: str, spark: SparkSession | None = None) -> list[tuple[str, float]]:
    """Lê os Parquet do diretório, registra as views e executa a consulta SQL."""
    spark = spark or obter_spark()
    diretorio = Path(entrada)
    if not diretorio.is_dir():
        raise NotADirectoryError(f"a entrada do estágio sql deve ser um diretório: {entrada}")
    spark.read.parquet(str(diretorio / "events.parquet")).createOrReplaceTempView("events")
    spark.read.parquet(str(diretorio / "products.parquet")).createOrReplaceTempView("products")
    linhas = spark.sql(CONSULTA_RECEITA_POR_CATEGORIA).collect()
    return [(linha["category"], float(linha["revenue"])) for linha in linhas]


def executar(entrada: str, saida: str, spark: SparkSession | None = None) -> list[tuple[str, float]]:
    """Grava ``revenue_by_category.csv`` (``category,revenue``)."""
    resultado = calcular(entrada, spark)
    gravar_csv(saida, ["category", "revenue"], [(c, dinheiro(r)) for c, r in resultado])
    return resultado

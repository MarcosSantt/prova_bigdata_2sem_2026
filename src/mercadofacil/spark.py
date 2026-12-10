"""Criação da SparkSession local usada pelos estágios Spark."""
from __future__ import annotations

import os
import tempfile

from pyspark.sql import SparkSession

_sessao: SparkSession | None = None


def obter_spark() -> SparkSession:
    """Devolve uma SparkSession local, reaproveitada dentro do mesmo processo.

    Configuração pensada para o container da correção: sem rede, sem UI e com
    poucas partições de shuffle, já que a amostra tem dezenas de linhas.
    """
    global _sessao
    if _sessao is None:
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        trabalho = tempfile.mkdtemp(prefix="mercadofacil-spark-")
        _sessao = (
            SparkSession.builder.master("local[2]")
            .appName("mercadofacil")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.default.parallelism", "4")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.local.dir", trabalho)
            .config("spark.sql.warehouse.dir", os.path.join(trabalho, "warehouse"))
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.jars.ivy", os.path.join(trabalho, "ivy"))
            .getOrCreate()
        )
        _sessao.sparkContext.setLogLevel("ERROR")
    return _sessao


def encerrar_spark() -> None:
    """Encerra a SparkSession, se houver uma ativa."""
    global _sessao
    if _sessao is not None:
        _sessao.stop()
        _sessao = None

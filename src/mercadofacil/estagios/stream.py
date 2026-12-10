"""Estágio ``stream``: contagem de eventos por tipo consumindo um fluxo.

O arquivo ``events.jsonl`` é tratado como a origem de um fluxo: um *produtor*
publica as linhas em lotes (arquivos) num diretório de chegada, e o Spark
Structured Streaming consome esse diretório em micro-lotes
(``maxFilesPerTrigger=1``), mantendo o estado da contagem por ``event_type``
entre os lotes. A saída é o resultado acumulado depois de consumir todo o
fluxo (gatilho ``availableNow``).
"""
from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

from mercadofacil.saida import gravar_csv
from mercadofacil.spark import obter_spark

ESQUEMA_EVENTO = StructType(
    [
        StructField("event_id", StringType()),
        StructField("user_id", LongType()),
        StructField("product_id", LongType()),
        StructField("event_type", StringType()),
        StructField("price", DoubleType()),
        StructField("ts", LongType()),
    ]
)

EVENTOS_POR_LOTE_MINIMO = 20
MAXIMO_DE_LOTES = 20


def tamanho_do_lote(total_eventos: int) -> int:
    """Lotes de pelo menos 20 eventos, limitados a ~20 micro-lotes no total.

    Na amostra (60 eventos) isso dá 3 lotes de 20; em escala (5 M) dá 20 lotes
    de 250 mil, evitando o custo fixo de agendar centenas de milhares de micro-lotes.
    """
    return max(EVENTOS_POR_LOTE_MINIMO, -(-total_eventos // MAXIMO_DE_LOTES))


def publicar_lotes(entrada: Path, chegada: Path, eventos_por_lote: int | None = None) -> int:
    """Produtor: publica o arquivo de eventos em lotes numerados no diretório de chegada."""
    chegada.mkdir(parents=True, exist_ok=True)
    if eventos_por_lote is None:
        with entrada.open("r", encoding="utf-8") as arquivo:
            eventos_por_lote = tamanho_do_lote(sum(1 for linha in arquivo if linha.strip()))
    lote: list[str] = []
    numero = 0

    def descarregar() -> None:
        nonlocal numero, lote
        if lote:
            (chegada / f"lote-{numero:06d}.jsonl").write_text("".join(lote), encoding="utf-8")
            numero += 1
            lote = []

    with entrada.open("r", encoding="utf-8") as arquivo:
        for linha in arquivo:
            if linha.strip():
                lote.append(linha if linha.endswith("\n") else linha + "\n")
            if len(lote) >= eventos_por_lote:
                descarregar()
    descarregar()
    return numero


def contar_em_fluxo(spark: SparkSession, chegada: Path, checkpoint: Path) -> dict[str, int]:
    """Consome o diretório de chegada como fluxo e devolve a contagem acumulada."""
    estado: dict[str, int] = {}

    def receber_micro_lote(lote: DataFrame, _id_lote: int) -> None:
        # Em outputMode "complete" cada micro-lote traz o estado agregado inteiro.
        estado.clear()
        for linha in lote.collect():
            estado[linha["event_type"]] = int(linha["count"])

    fluxo = (
        spark.readStream.schema(ESQUEMA_EVENTO)
        .option("maxFilesPerTrigger", 1)
        .json(str(chegada))
    )
    contagem = fluxo.where("event_type IS NOT NULL").groupBy("event_type").count()
    consulta = (
        contagem.writeStream.outputMode("complete")
        .foreachBatch(receber_micro_lote)
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start()
    )
    consulta.awaitTermination()
    return dict(estado)


def calcular(entrada: str, spark: SparkSession | None = None) -> dict[str, int]:
    """Publica os eventos em lotes e consome-os em streaming."""
    spark = spark or obter_spark()
    trabalho = Path(tempfile.mkdtemp(prefix="mercadofacil-stream-"))
    try:
        publicar_lotes(Path(entrada), trabalho / "chegada")
        return contar_em_fluxo(spark, trabalho / "chegada", trabalho / "checkpoint")
    finally:
        shutil.rmtree(trabalho, ignore_errors=True)


def executar(entrada: str, saida: str, spark: SparkSession | None = None) -> dict[str, int]:
    """Grava ``event_counts.csv`` (``event_type,count``) ordenado por ``event_type``."""
    contagens = calcular(entrada, spark)
    gravar_csv(saida, ["event_type", "count"], sorted(contagens.items()))
    return contagens

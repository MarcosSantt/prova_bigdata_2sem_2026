"""Job ETL da MercadoFacil: raw → silver (+ quarentena) → gold.

Roda em dois ambientes com o mesmo código:

* **AWS Glue 4.0** (``glueetl``): recebe ``--entrada`` e ``--saida`` como
  caminhos ``s3://`` pelos argumentos do job;
* **localmente** (container da prova): ``python aws-lab/job/etl_mercadofacil.py
  --entrada <dir_raw> --saida <dir_lake>``, com entrada e saída em disco.

Camadas gravadas em ``--saida``:

* ``silver/<tabela>/``: Parquet tipado e validado (eventos particionados por ano e mês);
* ``quarentena/<tabela>/``: registros rejeitados, com a linha original e o motivo;
* ``gold/receita_por_categoria/`` e ``gold/funil_mensal/``: tabelas de negócio.

As regras de validação estão descritas em ``aws-lab/REGRAS_SILVER.md``.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from typing import Callable

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

DOMINIO_EVENT_TYPE = ("view", "add_to_cart", "purchase")
INTEIRO = r"^-?[0-9]+$"

ESQUEMA_EVENTO_TEXTO = StructType(
    [StructField(c, StringType()) for c in ("event_id", "user_id", "product_id", "event_type", "price", "ts")]
)
ESQUEMA_PRODUTO_TEXTO = StructType(
    [StructField(c, StringType()) for c in ("product_id", "category", "brand", "price", "title")]
)
ESQUEMA_REVIEW_TEXTO = StructType(
    [StructField(c, StringType()) for c in ("review_id", "product_id", "rating", "text")]
)


# --------------------------------------------------------------------- utilidades
def log(mensagem: str) -> None:
    """Log simples em stdout (vai para o CloudWatch no Glue)."""
    print(f"[etl] {time.strftime('%Y-%m-%d %H:%M:%S')} {mensagem}", flush=True)


def vazio(coluna: Column) -> Column:
    """Verdadeiro quando o texto é nulo ou só tem espaços."""
    return coluna.isNull() | (F.trim(coluna) == "")


def nao_inteiro(coluna: Column) -> Column:
    return vazio(coluna) | ~F.trim(coluna).rlike(INTEIRO)


def preco_invalido(coluna: Column) -> Column:
    numero = F.trim(coluna).cast("double")
    return vazio(coluna) | numero.isNull() | F.isnan(numero) | (numero <= 0) | (numero > 1_000_000)


def aplicar_regras(df: DataFrame, regras: list[tuple[str, Column]]) -> DataFrame:
    """Adiciona a coluna ``motivo`` com a PRIMEIRA regra violada (nulo = válido)."""
    motivo: Column = F.lit(None).cast("string")
    for nome, condicao in reversed(regras):
        motivo = F.when(condicao, F.lit(nome)).otherwise(motivo)
    return df.withColumn("motivo", motivo)


def marcar_duplicados(df: DataFrame, chave: str, ordem: list[Column]) -> DataFrame:
    """Entre os registros ainda válidos, mantém o primeiro por ``chave`` e marca os demais."""
    janela = Window.partitionBy(chave).orderBy(*ordem)
    validos = df.where(F.col("motivo").isNull()).withColumn("_n", F.row_number().over(janela))
    validos = validos.withColumn(
        "motivo", F.when(F.col("_n") > 1, F.lit("duplicado:" + chave)).otherwise(F.col("motivo"))
    ).drop("_n")
    return validos.unionByName(df.where(F.col("motivo").isNotNull()))


def separar(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Divide em (válidos, rejeitados)."""
    return df.where(F.col("motivo").isNull()).drop("motivo"), df.where(F.col("motivo").isNotNull())


def gravar_quarentena(rejeitados: DataFrame, destino: str, data_processamento: str) -> None:
    (
        rejeitados.select(
            F.col("registro_original"),
            F.col("motivo"),
            F.lit(data_processamento).alias("data_processamento"),
        )
        .write.mode("overwrite")
        .json(destino)
    )


def ler_linhas_json(spark: SparkSession, caminho: str, esquema: StructType) -> DataFrame:
    """Lê JSON Lines como texto e interpreta cada linha com todos os campos como texto."""
    linhas = spark.read.text(caminho).where(F.trim(F.col("value")) != "")
    return linhas.select(
        F.col("value").alias("registro_original"),
        F.from_json(F.col("value"), esquema).alias("r"),
        # from_json não devolve nulo para linha malformada em todas as versões do
        # Spark; get_json_object devolve nulo sempre que o texto não é um objeto JSON.
        (F.get_json_object(F.col("value"), "$").isNull() | ~F.trim(F.col("value")).startswith("{")).alias(
            "_json_invalido"
        ),
    ).select("registro_original", "r.*", "_json_invalido")


# --------------------------------------------------------------------- produtos
def processar_produtos(spark: SparkSession, entrada: str) -> tuple[DataFrame, DataFrame]:
    bruto = (
        spark.read.option("multiLine", True)
        .schema(ESQUEMA_PRODUTO_TEXTO)
        .json(f"{entrada}/products.json")
        .withColumn("registro_original", F.to_json(F.struct(*[F.col(c) for c in ESQUEMA_PRODUTO_TEXTO.names])))
    )
    regras = [
        ("product_id_invalido", nao_inteiro(F.col("product_id"))),
        ("category_nula", vazio(F.col("category"))),
        ("brand_nula", vazio(F.col("brand"))),
        ("preco_invalido", preco_invalido(F.col("price"))),
        ("title_nulo", vazio(F.col("title"))),
    ]
    marcado = marcar_duplicados(
        aplicar_regras(bruto, regras), "product_id", [F.col("registro_original")]
    )
    validos, rejeitados = separar(marcado)
    silver = validos.select(
        F.trim("product_id").cast("bigint").alias("product_id"),
        F.lower(F.trim("category")).alias("category"),
        F.trim("brand").alias("brand"),
        F.round(F.trim("price").cast("double"), 2).alias("price"),
        F.trim("title").alias("title"),
    )
    return silver, rejeitados


# ---------------------------------------------------------------------- eventos
def processar_eventos(spark: SparkSession, entrada: str, produtos: DataFrame) -> tuple[DataFrame, DataFrame]:
    bruto = ler_linhas_json(spark, f"{entrada}/events.jsonl", ESQUEMA_EVENTO_TEXTO)
    ids_produto = produtos.select(F.col("product_id").alias("_pid"), F.lit(True).alias("_existe"))
    bruto = bruto.join(
        F.broadcast(ids_produto), F.trim(F.col("product_id")).cast("bigint") == F.col("_pid"), "left"
    ).drop("_pid")
    regras = [
        ("json_invalido", F.col("_json_invalido")),
        ("event_id_nulo", vazio(F.col("event_id"))),
        ("user_id_invalido", nao_inteiro(F.col("user_id"))),
        ("product_id_invalido", nao_inteiro(F.col("product_id"))),
        ("event_type_fora_do_dominio", ~F.coalesce(F.col("event_type").isin(*DOMINIO_EVENT_TYPE), F.lit(False))),
        ("preco_invalido", preco_invalido(F.col("price"))),
        ("ts_invalido", nao_inteiro(F.col("ts")) | (F.trim(F.col("ts")).cast("bigint") <= 0)),
        ("produto_inexistente", F.col("_existe").isNull()),
    ]
    marcado = marcar_duplicados(
        aplicar_regras(bruto, regras).drop("_existe", "_json_invalido"),
        "event_id",
        [F.trim(F.col("ts")).cast("bigint"), F.col("registro_original")],
    )
    validos, rejeitados = separar(marcado)
    ts = F.trim("ts").cast("bigint")
    silver = validos.select(
        F.trim("event_id").alias("event_id"),
        F.trim("user_id").cast("bigint").alias("user_id"),
        F.trim("product_id").cast("bigint").alias("product_id"),
        F.col("event_type"),
        F.round(F.trim("price").cast("double"), 2).alias("price"),
        ts.alias("ts"),
        F.to_timestamp(F.from_unixtime(ts)).alias("event_time"),
        F.year(F.from_unixtime(ts)).alias("ano"),
        F.month(F.from_unixtime(ts)).alias("mes"),
    )
    return silver, rejeitados


# ---------------------------------------------------------------------- reviews
def processar_reviews(spark: SparkSession, entrada: str, produtos: DataFrame) -> tuple[DataFrame, DataFrame]:
    bruto = ler_linhas_json(spark, f"{entrada}/reviews.jsonl", ESQUEMA_REVIEW_TEXTO)
    ids_produto = produtos.select(F.col("product_id").alias("_pid"), F.lit(True).alias("_existe"))
    bruto = bruto.join(
        F.broadcast(ids_produto), F.trim(F.col("product_id")).cast("bigint") == F.col("_pid"), "left"
    ).drop("_pid")
    nota = F.trim(F.col("rating")).cast("int")
    regras = [
        ("json_invalido", F.col("_json_invalido")),
        ("review_id_nulo", vazio(F.col("review_id"))),
        ("product_id_invalido", nao_inteiro(F.col("product_id"))),
        ("rating_fora_da_escala", nao_inteiro(F.col("rating")) | ~nota.between(1, 5)),
        ("texto_nulo", vazio(F.col("text"))),
        ("produto_inexistente", F.col("_existe").isNull()),
    ]
    marcado = marcar_duplicados(
        aplicar_regras(bruto, regras).drop("_existe", "_json_invalido"), "review_id", [F.col("registro_original")]
    )
    validos, rejeitados = separar(marcado)
    silver = validos.select(
        F.trim("review_id").alias("review_id"),
        F.trim("product_id").cast("bigint").alias("product_id"),
        F.trim("rating").cast("int").alias("rating"),
        F.col("text"),
    )
    return silver, rejeitados


# ------------------------------------------------------------------------- gold
def gold_receita_por_categoria(eventos: DataFrame, produtos: DataFrame) -> DataFrame:
    """Mesma regra do estágio ``sql``: soma de ``price`` das compras por categoria."""
    eventos.createOrReplaceTempView("silver_events")
    produtos.createOrReplaceTempView("silver_products")
    return eventos.sparkSession.sql(
        """
        SELECT p.category                              AS category,
               CAST(ROUND(SUM(e.price), 2) AS DECIMAL(18,2)) AS revenue,
               COUNT(*)                                AS compras,
               CAST(ROUND(AVG(e.price), 2) AS DECIMAL(18,2)) AS ticket_medio
        FROM silver_events e
        JOIN silver_products p ON e.product_id = p.product_id
        WHERE e.event_type = 'purchase'
        GROUP BY p.category
        """
    )


def gold_funil_mensal(eventos: DataFrame) -> DataFrame:
    """Funil de conversão por mês: views, carrinhos, compras, taxas e receita."""
    agregado = eventos.groupBy("ano", "mes").agg(
        F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("views"),
        F.sum(F.when(F.col("event_type") == "add_to_cart", 1).otherwise(0)).alias("carrinhos"),
        F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("compras"),
        F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)).alias("_receita"),
        F.countDistinct("user_id").alias("usuarios_ativos"),
    )
    return agregado.select(
        "ano",
        "mes",
        "views",
        "carrinhos",
        "compras",
        "usuarios_ativos",
        F.round(F.col("carrinhos") / F.col("views") * 100, 2).alias("pct_view_para_carrinho"),
        F.round(F.col("compras") / F.col("carrinhos") * 100, 2).alias("pct_carrinho_para_compra"),
        F.round(F.col("compras") / F.col("views") * 100, 2).alias("pct_conversao_geral"),
        F.round(F.col("_receita"), 2).cast("decimal(18,2)").alias("receita"),
    )


# ------------------------------------------------------------------- orquestração
def executar(spark: SparkSession, entrada: str, saida: str) -> dict:
    entrada, saida = entrada.rstrip("/"), saida.rstrip("/")
    spark.conf.set("spark.sql.session.timeZone", "UTC")  # ano/mês derivados de ts em UTC
    data_processamento = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    metricas: dict[str, dict] = {}

    def concluir(nome: str, silver: DataFrame, rejeitados: DataFrame, gravar: Callable[[DataFrame], None]) -> DataFrame:
        silver = silver.cache()
        rejeitados = rejeitados.cache()
        gravar(silver)
        gravar_quarentena(rejeitados, f"{saida}/quarentena/{nome}", data_processamento)
        motivos = {l["motivo"]: l["count"] for l in rejeitados.groupBy("motivo").count().collect()}
        metricas[nome] = {"validos": silver.count(), "rejeitados": sum(motivos.values()), "motivos": motivos}
        log(f"{nome}: {json.dumps(metricas[nome], ensure_ascii=False, sort_keys=True)}")
        return silver

    produtos, rej = processar_produtos(spark, entrada)
    produtos = concluir(
        "products", produtos, rej, lambda df: df.write.mode("overwrite").parquet(f"{saida}/silver/products")
    )
    eventos, rej = processar_eventos(spark, entrada, produtos)
    eventos = concluir(
        "events",
        eventos,
        rej,
        lambda df: df.repartition("ano", "mes")
        .write.mode("overwrite")
        .partitionBy("ano", "mes")
        .parquet(f"{saida}/silver/events"),
    )
    reviews, rej = processar_reviews(spark, entrada, produtos)
    concluir("reviews", reviews, rej, lambda df: df.write.mode("overwrite").parquet(f"{saida}/silver/reviews"))

    receita = gold_receita_por_categoria(eventos, produtos).coalesce(1)
    receita.write.mode("overwrite").parquet(f"{saida}/gold/receita_por_categoria")
    funil = gold_funil_mensal(eventos).coalesce(1)
    funil.write.mode("overwrite").parquet(f"{saida}/gold/funil_mensal")

    for linha in receita.orderBy("category").collect():
        log(f"gold receita_por_categoria: {linha['category']} = {linha['revenue']}")
    metricas["gold"] = {"receita_por_categoria": receita.count(), "funil_mensal": funil.count()}
    log(f"métricas: {json.dumps(metricas, ensure_ascii=False, sort_keys=True)}")
    return metricas


def em_ambiente_glue() -> bool:
    """Detecta se as bibliotecas do AWS Glue estão disponíveis."""
    try:
        import awsglue  # noqa: F401
    except ImportError:
        return False
    return True


def main() -> None:
    if em_ambiente_glue():
        from awsglue.context import GlueContext
        from awsglue.job import Job
        from awsglue.utils import getResolvedOptions
        from pyspark.context import SparkContext

        args = getResolvedOptions(sys.argv, ["JOB_NAME", "entrada", "saida"])
        glue = GlueContext(SparkContext.getOrCreate())
        spark = glue.spark_session
        job = Job(glue)
        job.init(args["JOB_NAME"], args)
        executar(spark, args["entrada"], args["saida"])
        job.commit()
        return

    parser = argparse.ArgumentParser(description="ETL MercadoFacil (execução local)")
    parser.add_argument("--entrada", required=True, help="diretório com os arquivos raw")
    parser.add_argument("--saida", required=True, help="diretório do lake (silver, gold, quarentena)")
    args = parser.parse_args()
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("etl-mercadofacil-local")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        executar(spark, args.entrada, args.saida)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

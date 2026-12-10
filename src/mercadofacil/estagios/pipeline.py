"""Estágio ``pipeline``: executa os estágios em sequência e gera o resumo.

Recebe o diretório bruto da amostra, roda cada estágio num diretório
temporário (encadeando ``sql`` → ``dw`` → ``viz``) reaproveitando uma única
SparkSession, e grava ``pipeline_summary.json``. Opcionalmente mantém os
artefatos intermediários num diretório (usado para alimentar a API).
"""
from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from mercadofacil.estagios import dw, ml, nlp, nosql, rdd, sql, stream, viz, wordcount
from mercadofacil.saida import gravar_json
from mercadofacil.spark import obter_spark

ARQUIVOS_NECESSARIOS = (
    "titles.txt",
    "events.jsonl",
    "events.parquet",
    "products.json",
    "products.parquet",
    "reviews.jsonl",
    "features.parquet",
)


def executar_estagios(bruto: Path, destino: Path) -> dict:
    """Roda todos os estágios lendo de ``bruto`` e gravando em ``destino``."""
    faltando = [nome for nome in ARQUIVOS_NECESSARIOS if not (bruto / nome).exists()]
    if faltando:
        raise FileNotFoundError(f"arquivos ausentes no diretório de entrada: {', '.join(faltando)}")
    destino.mkdir(parents=True, exist_ok=True)
    spark = obter_spark()

    wordcount.executar(str(bruto / "titles.txt"), str(destino / "wordcount.csv"))
    contagens = stream.executar(str(bruto / "events.jsonl"), str(destino / "event_counts.csv"), spark)
    por_categoria = nosql.executar(str(bruto / "products.json"), str(destino / "catalog_query.json"))
    receita_usuarios = rdd.executar(str(bruto / "events.jsonl"), str(destino / "revenue_by_user.csv"), spark)
    sql.executar(str(bruto), str(destino / "revenue_by_category.csv"), spark)
    ranking = dw.executar(str(destino / "revenue_by_category.csv"), str(destino / "top_categories.csv"))
    viz.executar(str(destino / "top_categories.csv"), str(destino / "dashboard_dataset.csv"))
    acuracia = ml.executar(str(bruto / "features.parquet"), str(destino / "ml_metrics.json"))
    sentimentos = nlp.executar(str(bruto / "reviews.jsonl"), str(destino / "sentiment.csv"))

    contagem_sentimento = {"neg": 0, "neu": 0, "pos": 0}
    for _, _, sentimento in sentimentos:
        contagem_sentimento[sentimento] += 1

    categorias = [categoria for categoria, _, _ in ranking]
    return {
        "event_counts": dict(sorted(contagens.items())),
        "products_por_categoria": dict(sorted(por_categoria.items())),
        "usuarios_com_receita": len(receita_usuarios),
        "categorias_ranqueadas": categorias,
        "top_category": categorias[0] if categorias else None,
        "ml_accuracy": acuracia,
        "sentiment_counts": contagem_sentimento,
    }


def executar(entrada: str, saida: str, artefatos: str | None = None) -> dict:
    """Grava ``pipeline_summary.json``; se ``artefatos`` for dado, mantém as saídas lá."""
    bruto = Path(entrada)
    if not bruto.is_dir():
        raise NotADirectoryError(f"a entrada do pipeline deve ser um diretório: {entrada}")
    if artefatos:
        resumo = executar_estagios(bruto, Path(artefatos))
    else:
        temporario = Path(tempfile.mkdtemp(prefix="mercadofacil-pipeline-"))
        try:
            resumo = executar_estagios(bruto, temporario)
        finally:
            shutil.rmtree(temporario, ignore_errors=True)
    gravar_json(saida, resumo)
    if artefatos:
        gravar_json(Path(artefatos) / "pipeline_summary.json", resumo)
    return resumo

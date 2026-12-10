"""Estágio ``nlp``: sentimento das avaliações por léxico."""
from __future__ import annotations

import json
from pathlib import Path

from mercadofacil.saida import gravar_csv

POSITIVOS = frozenset(
    "excelente adorei recomendo otima rapida satisfeito perfeito funcionou bem "
    "gostei muito bastante super qualidade".split()
)
NEGATIVOS = frozenset("pessimo quebrou nao ruim defeito horrivel decepcionado fraco perda".split())


def classificar(texto: str) -> tuple[int, str]:
    """Devolve ``(quantidade_de_tokens, sentimento)`` de um texto."""
    tokens = texto.split()
    positivos = sum(1 for t in tokens if t in POSITIVOS)
    negativos = sum(1 for t in tokens if t in NEGATIVOS)
    if positivos > negativos:
        sentimento = "pos"
    elif negativos > positivos:
        sentimento = "neg"
    else:
        sentimento = "neu"
    return len(tokens), sentimento


def calcular(entrada: str) -> list[tuple[str, int, str]]:
    """Classifica cada review e ordena por ``review_id``."""
    resultado: list[tuple[str, int, str]] = []
    with Path(entrada).open("r", encoding="utf-8") as arquivo:
        for linha in arquivo:
            if not linha.strip():
                continue
            review = json.loads(linha)
            tokens, sentimento = classificar(str(review.get("text") or ""))
            resultado.append((str(review["review_id"]), tokens, sentimento))
    resultado.sort(key=lambda r: r[0])
    return resultado


def executar(entrada: str, saida: str) -> list[tuple[str, int, str]]:
    """Grava ``sentiment.csv`` (``review_id,tokens,sentiment``)."""
    resultado = calcular(entrada)
    gravar_csv(saida, ["review_id", "tokens", "sentiment"], resultado)
    return resultado

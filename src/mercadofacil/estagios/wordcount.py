"""Estágio ``wordcount``: contagem de palavras no paradigma MapReduce.

As três fases do modelo do Hadoop ficam explícitas:

1. **map**: cada *split* da entrada (bloco de linhas) é processado por um
   *mapper* independente, que emite pares ``(palavra, 1)``. Um *combiner*
   soma localmente os pares repetidos antes de enviá-los, como no Hadoop.
2. **shuffle/sort**: os pares são particionados por ``hash(palavra) % R``
   (um particionador estável, CRC32) e ordenados por chave dentro de cada
   partição, de modo que todas as ocorrências de uma palavra cheguem ao mesmo
   *reducer*.
3. **reduce**: cada *reducer* soma os valores de cada chave da sua partição.

Mappers e reducers rodam em processos separados (``ProcessPoolExecutor``),
simulando nós de um cluster sem depender de HDFS dentro do container.
"""
from __future__ import annotations

import zlib
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from itertools import groupby
from operator import itemgetter
from pathlib import Path
from typing import Iterable

from mercadofacil.saida import gravar_csv

Par = tuple[str, int]

NUM_REDUCERS = 2
LINHAS_POR_SPLIT = 1000


def dividir_em_splits(linhas: list[str], tamanho: int = LINHAS_POR_SPLIT) -> list[list[str]]:
    """Divide a entrada em *splits*, como o HDFS divide um arquivo em blocos."""
    return [linhas[i : i + tamanho] for i in range(0, len(linhas), tamanho)] or [[]]


def mapper(split: list[str]) -> list[Par]:
    """Fase map + combiner: emite ``(palavra, 1)`` e combina localmente."""
    combinador: Counter[str] = Counter()
    for linha in split:
        for palavra in linha.split():
            combinador[palavra] += 1  # emissão de (palavra, 1) já combinada
    return list(combinador.items())


def particionar(chave: str, num_reducers: int = NUM_REDUCERS) -> int:
    """Particionador estável (CRC32), independente da semente de hash do Python."""
    return zlib.crc32(chave.encode("utf-8")) % num_reducers


def shuffle(saidas_map: Iterable[list[Par]], num_reducers: int = NUM_REDUCERS) -> list[list[Par]]:
    """Fase shuffle/sort: agrupa os pares por partição e ordena por chave."""
    particoes: list[list[Par]] = [[] for _ in range(num_reducers)]
    for pares in saidas_map:
        for palavra, contagem in pares:
            particoes[particionar(palavra, num_reducers)].append((palavra, contagem))
    for particao in particoes:
        particao.sort(key=itemgetter(0))
    return particoes


def reducer(particao: list[Par]) -> list[Par]:
    """Fase reduce: soma as contagens de cada palavra (entrada já ordenada)."""
    return [(palavra, sum(c for _, c in grupo)) for palavra, grupo in groupby(particao, key=itemgetter(0))]


def contar_palavras(linhas: list[str], paralelo: bool = True) -> list[Par]:
    """Executa map → shuffle → reduce e devolve o resultado ordenado."""
    splits = dividir_em_splits(linhas)
    if paralelo:
        with ProcessPoolExecutor(max_workers=NUM_REDUCERS) as executor:
            saidas_map = list(executor.map(mapper, splits))
            particoes = shuffle(saidas_map)
            saidas_reduce = list(executor.map(reducer, particoes))
    else:
        particoes = shuffle(mapper(s) for s in splits)
        saidas_reduce = [reducer(p) for p in particoes]
    resultado = [par for saida in saidas_reduce for par in saida]
    # Ordenação do contrato: count decrescente; empate por word crescente.
    resultado.sort(key=lambda par: (-par[1], par[0]))
    return resultado


def executar(entrada: str, saida: str) -> None:
    """Lê ``titles.txt`` e grava ``wordcount.csv`` (``word,count``)."""
    linhas = Path(entrada).read_text(encoding="utf-8").splitlines()
    gravar_csv(saida, ["word", "count"], contar_palavras(linhas))

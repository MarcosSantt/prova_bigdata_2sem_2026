"""Estágio ``nosql``: catálogo no modelo de documentos.

Cada produto é um **documento** autocontido (``product_id`` como ``_id``),
guardado numa **coleção** com índice secundário por ``category``. A contagem
de produtos por categoria é expressa como um *pipeline* de agregação no estilo
de um banco de documentos (``$group`` com ``$sum``), executado sobre a coleção.

Também implementa o *parser* e o *printer* do catálogo, com a propriedade
``parse(print(parse(x))) == parse(x)`` (verificada em ``tests/``).
"""
from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path
from typing import Any

from mercadofacil.saida import gravar_json

CAMPOS = ("product_id", "category", "brand", "price", "title")

Documento = dict[str, Any]


# ---------------------------------------------------------------- parser/printer
def parse(texto: str) -> list[Documento]:
    """Converte o texto do catálogo (array JSON) em documentos normalizados.

    ``product_id`` vira ``int``, ``price`` vira ``float`` e a ordem dos campos
    é sempre ``product_id, category, brand, price, title``.
    """
    bruto = json.loads(texto)
    if not isinstance(bruto, list):
        raise ValueError("o catálogo deve ser um array JSON de produtos")
    documentos: list[Documento] = []
    for item in bruto:
        if not isinstance(item, dict):
            raise ValueError(f"produto inválido: {item!r}")
        documentos.append(
            {
                "product_id": int(item["product_id"]),
                "category": str(item["category"]),
                "brand": str(item["brand"]),
                "price": float(item["price"]),
                "title": str(item["title"]),
            }
        )
    return documentos


def printer(documentos: list[Documento]) -> str:
    """Serializa os documentos de volta para o formato do catálogo (array JSON)."""
    return json.dumps(
        [{campo: doc[campo] for campo in CAMPOS} for doc in documentos],
        ensure_ascii=False,
        indent=2,
    )


# ------------------------------------------------------------------- coleção
class Colecao:
    """Coleção de documentos em memória, com chave primária e índices secundários."""

    def __init__(self, nome: str, indices: tuple[str, ...] = ()) -> None:
        self.nome = nome
        self._documentos: dict[Any, Documento] = {}
        self._indices: dict[str, dict[Any, set[Any]]] = {campo: defaultdict(set) for campo in indices}

    def inserir(self, documento: Documento, chave: str = "product_id") -> None:
        """Insere (ou substitui) um documento identificado por ``chave``."""
        _id = documento[chave]
        if _id in self._documentos:
            self._remover_dos_indices(_id)
        self._documentos[_id] = {"_id": _id, **documento}
        for campo, indice in self._indices.items():
            indice[documento.get(campo)].add(_id)

    def _remover_dos_indices(self, _id: Any) -> None:
        antigo = self._documentos[_id]
        for campo, indice in self._indices.items():
            indice[antigo.get(campo)].discard(_id)

    def buscar(self, filtro: dict[str, Any] | None = None) -> list[Documento]:
        """Consulta por igualdade de campos; usa o índice quando existir."""
        filtro = filtro or {}
        candidatos = self._documentos.keys()
        for campo, valor in filtro.items():
            if campo in self._indices:
                candidatos = self._indices[campo].get(valor, set())
                break
        return [
            doc
            for _id in candidatos
            for doc in [self._documentos[_id]]
            if all(doc.get(c) == v for c, v in filtro.items())
        ]

    def agregar(self, pipeline: list[dict[str, Any]]) -> list[Documento]:
        """Executa um pipeline de agregação (``$match``, ``$group`` com ``$sum``, ``$sort``)."""
        resultado: list[Documento] = list(self._documentos.values())
        for etapa in pipeline:
            (operador, especificacao), = etapa.items()
            if operador == "$match":
                resultado = [d for d in resultado if all(d.get(c) == v for c, v in especificacao.items())]
            elif operador == "$group":
                resultado = _agrupar(resultado, especificacao)
            elif operador == "$sort":
                for campo, direcao in reversed(list(especificacao.items())):
                    resultado.sort(key=lambda d: d[campo], reverse=direcao < 0)
            else:
                raise ValueError(f"operador de agregação não suportado: {operador}")
        return resultado


def _valor(documento: Documento, expressao: Any) -> Any:
    """Resolve ``"$campo"`` para o valor do campo; demais valores são literais."""
    if isinstance(expressao, str) and expressao.startswith("$"):
        return documento.get(expressao[1:])
    return expressao


def _agrupar(documentos: list[Documento], especificacao: dict[str, Any]) -> list[Documento]:
    grupos: dict[Any, Documento] = {}
    acumuladores = {k: v for k, v in especificacao.items() if k != "_id"}
    for doc in documentos:
        chave = _valor(doc, especificacao["_id"])
        grupo = grupos.setdefault(chave, {"_id": chave, **{k: 0 for k in acumuladores}})
        for campo, operacao in acumuladores.items():
            (operador, expressao), = operacao.items()
            if operador != "$sum":
                raise ValueError(f"acumulador não suportado: {operador}")
            grupo[campo] += _valor(doc, expressao)
    return list(grupos.values())


# ------------------------------------------------------------------- estágio
def carregar_catalogo(entrada: str) -> Colecao:
    """Carrega ``products.json`` numa coleção de produtos indexada por categoria."""
    catalogo = Colecao("produtos", indices=("category",))
    for documento in parse(Path(entrada).read_text(encoding="utf-8")):
        catalogo.inserir(documento)
    return catalogo


def contar_por_categoria(catalogo: Colecao) -> dict[str, int]:
    """Consulta de agregação: quantidade de produtos por categoria."""
    pipeline = [
        {"$group": {"_id": "$category", "quantidade": {"$sum": 1}}},
        {"$sort": {"_id": 1}},
    ]
    return {grupo["_id"]: grupo["quantidade"] for grupo in catalogo.agregar(pipeline)}


def executar(entrada: str, saida: str) -> dict[str, int]:
    """Grava ``catalog_query.json`` com ``{categoria: quantidade}``."""
    resultado = contar_por_categoria(carregar_catalogo(entrada))
    gravar_json(saida, resultado)
    return resultado

"""Propriedade de round-trip do catálogo: parse(print(parse(x))) == parse(x)."""
from __future__ import annotations

import json

from hypothesis import given, settings
from hypothesis import strategies as st

from conftest import AMOSTRA
from mercadofacil.estagios.nosql import CAMPOS, Colecao, contar_por_categoria, parse, printer

produto = st.fixed_dictionaries(
    {
        "product_id": st.one_of(st.integers(0, 10**9), st.integers(0, 10**9).map(str)),
        "category": st.text(max_size=20),
        "brand": st.text(max_size=20),
        "price": st.one_of(
            st.floats(min_value=0, max_value=1e7, allow_nan=False, allow_infinity=False),
            st.integers(0, 10**6),
        ),
        "title": st.text(max_size=40),
    }
)


@settings(max_examples=300, deadline=None)
@given(st.lists(produto, max_size=30))
def test_roundtrip_propriedade(produtos):
    x = json.dumps(produtos)
    assert parse(printer(parse(x))) == parse(x)


def test_roundtrip_amostra():
    x = (AMOSTRA / "products.json").read_text(encoding="utf-8")
    assert parse(printer(parse(x))) == parse(x)


def test_parser_normaliza_tipos_e_ordem():
    docs = parse('[{"title": "t", "price": "10", "brand": "b", "category": "c", "product_id": "7"}]')
    assert docs == [{"product_id": 7, "category": "c", "brand": "b", "price": 10.0, "title": "t"}]
    assert tuple(docs[0]) == CAMPOS
    assert isinstance(docs[0]["product_id"], int) and isinstance(docs[0]["price"], float)


def test_colecao_indice_e_agregacao():
    colecao = Colecao("produtos", indices=("category",))
    for i, cat in enumerate(["a", "b", "a"]):
        colecao.inserir({"product_id": i, "category": cat, "brand": "x", "price": 1.0, "title": "t"})
    colecao.inserir({"product_id": 1, "category": "a", "brand": "x", "price": 1.0, "title": "t"})  # atualização
    assert len(colecao.buscar({"category": "a"})) == 3
    assert colecao.buscar({"category": "b"}) == []
    assert contar_por_categoria(colecao) == {"a": 3}

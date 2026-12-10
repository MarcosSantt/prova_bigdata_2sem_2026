"""Testes de contrato de cada estágio, executados via run.sh sobre a amostra."""
from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

import referencia
from conftest import AMOSTRA, RAIZ, rodar


def ler_linhas(caminho: Path) -> list[list[str]]:
    with caminho.open(encoding="utf-8", newline="") as arquivo:
        return list(csv.reader(arquivo))


def bytes_sem_cr(caminho: Path) -> None:
    assert b"\r" not in caminho.read_bytes(), "o CSV deve usar apenas \\n"


@pytest.mark.parametrize(
    "estagio,entrada,nome,cabecalho",
    [
        ("wordcount", "titles.txt", "wordcount.csv", ["word", "count"]),
        ("stream", "events.jsonl", "event_counts.csv", ["event_type", "count"]),
        ("rdd", "events.jsonl", "revenue_by_user.csv", ["user_id", "revenue"]),
        ("sql", ".", "revenue_by_category.csv", ["category", "revenue"]),
        ("nlp", "reviews.jsonl", "sentiment.csv", ["review_id", "tokens", "sentiment"]),
    ],
)
def test_estagio_csv_executa_de_outro_diretorio(tmp_path, estagio, entrada, nome, cabecalho):
    saida = tmp_path / nome
    proc = rodar(estagio, "--input", str((AMOSTRA / entrada).resolve()), "--output", str(saida), cwd=tmp_path)
    assert proc.returncode == 0, proc.stderr
    assert saida.is_file()
    bytes_sem_cr(saida)
    assert ler_linhas(saida)[0] == cabecalho


def test_wordcount_valores(saidas):
    linhas = ler_linhas(saidas / "wordcount.csv")[1:]
    assert [(w, int(c)) for w, c in linhas] == referencia.wordcount(AMOSTRA)


def test_stream_valores(saidas):
    linhas = ler_linhas(saidas / "event_counts.csv")[1:]
    assert [(t, int(c)) for t, c in linhas] == referencia.event_counts(AMOSTRA)


def test_nosql_valores(saidas):
    conteudo = (saidas / "catalog_query.json").read_text(encoding="utf-8")
    assert json.loads(conteudo) == referencia.catalogo(AMOSTRA)
    assert list(json.loads(conteudo)) == sorted(json.loads(conteudo))


def test_rdd_valores(saidas):
    linhas = ler_linhas(saidas / "revenue_by_user.csv")[1:]
    assert [(int(u), r) for u, r in linhas] == referencia.receita_por_usuario(AMOSTRA)


def test_sql_valores(saidas):
    linhas = ler_linhas(saidas / "revenue_by_category.csv")[1:]
    assert [tuple(l) for l in linhas] == referencia.receita_por_categoria(AMOSTRA)


def test_dw_ranking(saidas):
    linhas = ler_linhas(saidas / "top_categories.csv")
    assert linhas[0] == ["category", "revenue", "rank"]
    esperado = sorted(referencia.receita_por_categoria(AMOSTRA), key=lambda p: (-float(p[1]), p[0]))[:5]
    assert [(c, r) for c, r, _ in linhas[1:]] == esperado
    assert [int(k) for _, _, k in linhas[1:]] == list(range(1, len(esperado) + 1))


def test_dw_desempate_e_limite(tmp_path):
    entrada = tmp_path / "revenue_by_category.csv"
    entrada.write_text(
        "category,revenue\nb,10.00\na,10.00\nc,30.50\nd,1.00\ne,2.00\nf,3.00\n", encoding="utf-8"
    )
    saida = tmp_path / "top_categories.csv"
    assert rodar("dw", "--input", str(entrada), "--output", str(saida)).returncode == 0
    assert saida.read_text(encoding="utf-8") == (
        "category,revenue,rank\nc,30.50,1\na,10.00,2\nb,10.00,3\nf,3.00,4\ne,2.00,5\n"
    )


def test_viz_participacao(saidas):
    linhas = ler_linhas(saidas / "dashboard_dataset.csv")
    assert linhas[0] == ["category", "revenue", "rank", "pct_share"]
    total = sum(float(r) for _, r, _, _ in linhas[1:])
    for categoria, receita, _, participacao in linhas[1:]:
        assert participacao == f"{float(receita) / total * 100:.2f}"
    assert abs(sum(float(p) for *_, p in linhas[1:]) - 100) < 0.05


def test_ml_acuracia(saidas):
    metrica = json.loads((saidas / "ml_metrics.json").read_text(encoding="utf-8"))
    assert list(metrica) == ["accuracy"]
    assert 0.0 <= metrica["accuracy"] <= 1.0
    assert metrica["accuracy"] == round(metrica["accuracy"], 4)


def test_nlp_regras(tmp_path):
    entrada = tmp_path / "reviews.jsonl"
    entrada.write_text(
        '{"review_id": "r2", "product_id": 1, "rating": 1, "text": "pessimo nao recomendo"}\n'
        '{"review_id": "r1", "product_id": 1, "rating": 5, "text": "muito bom   super"}\n'
        '{"review_id": "r3", "product_id": 1, "rating": 3, "text": "ok"}\n'
        '{"review_id": "r4", "product_id": 1, "rating": 3, "text": "recomendo nao"}\n',
        encoding="utf-8",
    )
    saida = tmp_path / "sentiment.csv"
    assert rodar("nlp", "--input", str(entrada), "--output", str(saida)).returncode == 0
    assert saida.read_text(encoding="utf-8") == (
        "review_id,tokens,sentiment\nr1,3,pos\nr2,3,neg\nr3,1,neu\nr4,2,neu\n"
    )


def test_pipeline_resumo(saidas):
    resumo = json.loads((saidas / "pipeline_summary.json").read_text(encoding="utf-8"))
    assert sorted(resumo) == sorted([
        "event_counts", "products_por_categoria", "usuarios_com_receita",
        "categorias_ranqueadas", "top_category", "ml_accuracy", "sentiment_counts",
    ])
    assert resumo["event_counts"] == dict(referencia.event_counts(AMOSTRA))
    assert resumo["products_por_categoria"] == referencia.catalogo(AMOSTRA)
    assert resumo["usuarios_com_receita"] == len(referencia.receita_por_usuario(AMOSTRA))
    assert resumo["top_category"] == resumo["categorias_ranqueadas"][0]
    assert sorted(resumo["sentiment_counts"]) == ["neg", "neu", "pos"]
    assert sum(resumo["sentiment_counts"].values()) == 15


def test_saida_deterministica(tmp_path):
    for estagio, entrada in (("rdd", "events.jsonl"), ("stream", "events.jsonl")):
        a, b = tmp_path / f"{estagio}-a.csv", tmp_path / f"{estagio}-b.csv"
        assert rodar(estagio, "--input", str(AMOSTRA / entrada), "--output", str(a)).returncode == 0
        assert rodar(estagio, "--input", str(AMOSTRA / entrada), "--output", str(b)).returncode == 0
        assert a.read_bytes() == b.read_bytes()


@pytest.mark.parametrize(
    "argumentos",
    [
        ("inexistente", "--input", str(AMOSTRA), "--output", "x.csv"),
        ("wordcount", "--input", "/caminho/que/nao/existe.txt", "--output", "x.csv"),
        ("wordcount", "--input", str(AMOSTRA / "titles.txt")),
        ("sql", "--input", str(AMOSTRA / "events.jsonl"), "--output", "x.csv"),
    ],
)
def test_erros_retornam_codigo_diferente_de_zero(tmp_path, argumentos):
    assert rodar(*argumentos, cwd=tmp_path).returncode != 0


def test_run_sh_executavel():
    assert (RAIZ / "run.sh").stat().st_mode & 0o111


def test_stream_tamanho_do_lote():
    from mercadofacil.estagios.stream import tamanho_do_lote

    assert tamanho_do_lote(60) == 20
    assert tamanho_do_lote(5_000_000) == 250_000
    assert tamanho_do_lote(0) == 20

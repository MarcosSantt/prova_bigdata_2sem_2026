"""Testes da API: contrato, erros e requisições concorrentes."""
from __future__ import annotations

import json
import socket
import subprocess
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import pytest

from conftest import RUN_SH


def porta_livre() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def api(saidas):
    porta = porta_livre()
    processo = subprocess.Popen(
        [str(RUN_SH), "api", "--input", str(saidas), "--port", str(porta)],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    base = f"http://127.0.0.1:{porta}"
    inicio = time.monotonic()
    while time.monotonic() - inicio < 30:
        try:
            urllib.request.urlopen(base + "/health", timeout=1)
            break
        except OSError:
            time.sleep(0.1)
    else:
        processo.kill()
        pytest.fail("a API não ficou pronta em 30 s")
    yield base
    processo.terminate()
    processo.wait(timeout=10)


def chamar(base: str, caminho: str, metodo: str = "GET"):
    pedido = urllib.request.Request(base + caminho, method=metodo)
    try:
        with urllib.request.urlopen(pedido, timeout=5) as resposta:
            return resposta.status, resposta.headers, resposta.read().decode("utf-8")
    except urllib.error.HTTPError as erro:
        return erro.code, erro.headers, erro.read().decode("utf-8")


def test_health(api):
    status, headers, corpo = chamar(api, "/health")
    assert status == 200 and json.loads(corpo) == {"status": "ok"}
    assert headers["Content-Type"].startswith("application/json")


def test_receita_por_categoria(api, saidas):
    status, _, corpo = chamar(api, "/receita-por-categoria")
    dados = json.loads(corpo)
    assert status == 200
    assert [d["category"] for d in dados] == sorted(d["category"] for d in dados)
    assert all(isinstance(d["revenue"], str) and len(d["revenue"].split(".")[1]) == 2 for d in dados)
    linhas = (saidas / "revenue_by_category.csv").read_text(encoding="utf-8").splitlines()[1:]
    assert [f'{d["category"]},{d["revenue"]}' for d in dados] == linhas


def test_receita_de_uma_categoria(api):
    _, _, corpo = chamar(api, "/receita-por-categoria")
    primeira = json.loads(corpo)[0]
    status, _, corpo = chamar(api, f'/receita-por-categoria/{primeira["category"]}')
    assert status == 200 and json.loads(corpo) == primeira


def test_categoria_inexistente(api):
    status, _, corpo = chamar(api, "/receita-por-categoria/nao-existe")
    assert status == 404 and "erro" in json.loads(corpo)


def test_top_categorias(api):
    status, _, corpo = chamar(api, "/top-categorias")
    dados = json.loads(corpo)
    assert status == 200
    assert [d["rank"] for d in dados] == list(range(1, len(dados) + 1))
    assert all(isinstance(d["rank"], int) and isinstance(d["pct_share"], str) for d in dados)
    assert all(sorted(d) == ["category", "pct_share", "rank", "revenue"] for d in dados)


def test_resumo(api, saidas):
    status, _, corpo = chamar(api, "/resumo")
    assert status == 200
    assert json.loads(corpo) == json.loads((saidas / "pipeline_summary.json").read_text(encoding="utf-8"))
    assert corpo == json.dumps(json.loads(corpo), ensure_ascii=False, sort_keys=True)


def test_caminho_inexistente(api):
    status, _, corpo = chamar(api, "/nada")
    assert status == 404 and "erro" in json.loads(corpo)


@pytest.mark.parametrize("metodo", ["POST", "PUT", "DELETE", "PATCH"])
def test_metodo_nao_permitido(api, metodo):
    status, headers, corpo = chamar(api, "/health", metodo)
    assert status == 405 and "erro" in json.loads(corpo)
    assert headers["Allow"] == "GET"


def test_requisicoes_concorrentes(api):
    caminhos = ["/health", "/resumo", "/top-categorias", "/receita-por-categoria"] * 25
    with ThreadPoolExecutor(max_workers=20) as executor:
        status = list(executor.map(lambda c: chamar(api, c)[0], caminhos))
    assert status == [200] * len(caminhos)


def test_entrada_sem_arquivos_falha(tmp_path):
    proc = subprocess.run([str(RUN_SH), "api", "--input", str(tmp_path)], capture_output=True, timeout=60)
    assert proc.returncode != 0

"""Estágio ``api``: serviço HTTP de consulta aos resultados do pipeline.

Servidor da biblioteca padrão (``ThreadingHTTPServer``): cada requisição é
atendida numa *thread* própria, então clientes concorrentes não se bloqueiam.
Os arquivos são lidos uma única vez na inicialização e mantidos em memória
como estruturas imutáveis; a API só consulta, nunca escreve.
"""
from __future__ import annotations

import json
import sys
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import MappingProxyType
from typing import Any
from urllib.parse import unquote, urlsplit

from mercadofacil.saida import ler_csv

ARQUIVOS = (
    "revenue_by_category.csv",
    "top_categories.csv",
    "dashboard_dataset.csv",
    "pipeline_summary.json",
)
ROTAS_FIXAS = ("/health", "/receita-por-categoria", "/top-categorias", "/resumo")
PREFIXO_CATEGORIA = "/receita-por-categoria/"


class Dados:
    """Resultados carregados na inicialização (somente leitura)."""

    def __init__(self, diretorio: str | Path) -> None:
        base = Path(diretorio)
        if not base.is_dir():
            raise NotADirectoryError(f"a entrada da API deve ser um diretório: {diretorio}")
        faltando = [nome for nome in ARQUIVOS if not (base / nome).is_file()]
        if faltando:
            raise FileNotFoundError(f"arquivos ausentes para a API: {', '.join(faltando)}")

        receitas = sorted(
            ({"category": l["category"], "revenue": l["revenue"]} for l in ler_csv(base / "revenue_by_category.csv")),
            key=lambda r: r["category"],
        )
        self.receita_por_categoria: tuple[dict[str, str], ...] = tuple(receitas)
        self.receita_indexada = MappingProxyType({r["category"]: r for r in receitas})
        self.top_categorias: tuple[dict[str, Any], ...] = tuple(
            sorted(
                (
                    {
                        "category": l["category"],
                        "revenue": l["revenue"],
                        "rank": int(l["rank"]),
                        "pct_share": l["pct_share"],
                    }
                    for l in ler_csv(base / "dashboard_dataset.csv")
                ),
                key=lambda r: r["rank"],
            )
        )
        self.resumo: dict[str, Any] = json.loads((base / "pipeline_summary.json").read_text(encoding="utf-8"))


def criar_manipulador(dados: Dados) -> type[BaseHTTPRequestHandler]:
    """Cria a classe que atende as requisições, com acesso aos dados carregados."""

    class Manipulador(BaseHTTPRequestHandler):
        server_version = "MercadoFacilAPI/1.0"
        protocol_version = "HTTP/1.1"

        # ------------------------------------------------------------ resposta
        def _responder(self, status: int, corpo: Any, extras: dict[str, str] | None = None) -> None:
            conteudo = json.dumps(corpo, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(conteudo)))
            for nome, valor in (extras or {}).items():
                self.send_header(nome, valor)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(conteudo)

        def _caminho(self) -> str:
            caminho = urlsplit(self.path).path
            if len(caminho) > 1 and caminho.endswith("/"):
                caminho = caminho.rstrip("/")
            return caminho

        def _rota_existe(self, caminho: str) -> bool:
            return caminho in ROTAS_FIXAS or (
                caminho.startswith(PREFIXO_CATEGORIA) and len(caminho) > len(PREFIXO_CATEGORIA)
            )

        # -------------------------------------------------------------- GET
        def do_GET(self) -> None:  # noqa: N802 (nome exigido pela biblioteca)
            caminho = self._caminho()
            if caminho == "/health":
                self._responder(HTTPStatus.OK, {"status": "ok"})
            elif caminho == "/receita-por-categoria":
                self._responder(HTTPStatus.OK, list(dados.receita_por_categoria))
            elif caminho == "/top-categorias":
                self._responder(HTTPStatus.OK, list(dados.top_categorias))
            elif caminho == "/resumo":
                self._responder(HTTPStatus.OK, dados.resumo)
            elif self._rota_existe(caminho):
                categoria = unquote(caminho[len(PREFIXO_CATEGORIA):])
                registro = dados.receita_indexada.get(categoria)
                if registro is None:
                    self._responder(HTTPStatus.NOT_FOUND, {"erro": f"categoria não encontrada: {categoria}"})
                else:
                    self._responder(HTTPStatus.OK, dict(registro))
            else:
                self._responder(HTTPStatus.NOT_FOUND, {"erro": f"caminho não encontrado: {caminho}"})

        # ------------------------------------------- demais métodos HTTP
        def _metodo_nao_permitido(self) -> None:
            # Descarta um eventual corpo para manter a conexão consistente.
            tamanho = int(self.headers.get("Content-Length") or 0)
            if tamanho:
                self.rfile.read(tamanho)
            caminho = self._caminho()
            if self._rota_existe(caminho):
                self._responder(
                    HTTPStatus.METHOD_NOT_ALLOWED,
                    {"erro": f"método {self.command} não permitido em {caminho}"},
                    {"Allow": "GET"},
                )
            else:
                self._responder(HTTPStatus.NOT_FOUND, {"erro": f"caminho não encontrado: {caminho}"})

        do_POST = do_PUT = do_PATCH = do_DELETE = do_HEAD = do_OPTIONS = _metodo_nao_permitido  # noqa: N815

        def log_message(self, formato: str, *args: Any) -> None:
            sys.stderr.write(f"[api] {self.address_string()} {formato % args}\n")

    return Manipulador


def criar_servidor(diretorio: str, porta: int = 8000, host: str = "0.0.0.0") -> ThreadingHTTPServer:
    """Carrega os dados e cria o servidor (sem iniciar o laço de atendimento)."""
    dados = Dados(diretorio)
    servidor = ThreadingHTTPServer((host, porta), criar_manipulador(dados))
    servidor.daemon_threads = True
    return servidor


def executar(entrada: str, porta: int = 8000) -> None:
    """Sobe a API em primeiro plano até ser interrompida."""
    servidor = criar_servidor(entrada, porta)
    print(f"[api] escutando em http://0.0.0.0:{porta}", file=sys.stderr, flush=True)
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        servidor.server_close()

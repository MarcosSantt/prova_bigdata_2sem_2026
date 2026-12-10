"""Interface de linha de comando: ``run.sh <estagio> --input <entrada> --output <saida>``."""
from __future__ import annotations

import argparse
import signal
import sys
from pathlib import Path

ESTAGIOS = ("wordcount", "stream", "nosql", "rdd", "sql", "ml", "nlp", "dw", "viz", "pipeline", "api")


def _argumentos(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="run.sh", description="Estágios da plataforma MercadoFacil")
    parser.add_argument("estagio", choices=ESTAGIOS, help="estágio a executar")
    parser.add_argument("--input", required=True, help="arquivo ou diretório de entrada")
    parser.add_argument("--output", help="arquivo de saída (não usado no estágio api)")
    parser.add_argument("--port", type=int, default=8000, help="porta da API (padrão 8000)")
    parser.add_argument("--artefatos", help="pipeline: diretório para manter as saídas intermediárias")
    args = parser.parse_args(argv)
    if args.estagio != "api" and not args.output:
        parser.error("--output é obrigatório para este estágio")
    return args


def executar_estagio(args: argparse.Namespace) -> None:
    """Importa e executa somente o estágio pedido (evita subir o Spark sem necessidade)."""
    entrada, saida = args.input, args.output
    if args.estagio == "api":
        from mercadofacil.estagios import api

        signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
        api.executar(entrada, args.port)
    elif args.estagio == "pipeline":
        from mercadofacil.estagios import pipeline

        pipeline.executar(entrada, saida, args.artefatos)
    else:
        import importlib

        modulo = importlib.import_module(f"mercadofacil.estagios.{args.estagio}")
        modulo.executar(entrada, saida)


def main(argv: list[str] | None = None) -> int:
    """Ponto de entrada; devolve 0 em sucesso e diferente de 0 em qualquer erro."""
    args = _argumentos(sys.argv[1:] if argv is None else argv)
    if not Path(args.input).exists():
        print(f"erro: entrada inexistente: {args.input}", file=sys.stderr)
        return 1
    try:
        executar_estagio(args)
    except Exception as erro:  # noqa: BLE001 - qualquer falha vira código de saída 1
        print(f"erro no estágio {args.estagio}: {erro}", file=sys.stderr)
        return 1
    finally:
        if "mercadofacil.spark" in sys.modules:
            from mercadofacil.spark import encerrar_spark

            encerrar_spark()
    return 0

#!/usr/bin/env bash
# Interface de Execução da prova: ./run.sh <estagio> --input <entrada> --output <saida>
# Funciona a partir de qualquer diretório: resolve a raiz do repositório pelo
# caminho deste script e delega ao pacote Python "mercadofacil".
set -euo pipefail

RAIZ="$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")" && pwd)"
export PYTHONPATH="${RAIZ}/src${PYTHONPATH:+:${PYTHONPATH}}"
PYTHON_BIN="${PYTHON_BIN:-python3}"

# Container sem rede: o nome do host pode não ser resolvível. O Spark passa a
# usar o loopback, e HOME aponta para um diretório gravável se não houver um.
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export SPARK_LOCAL_HOSTNAME="${SPARK_LOCAL_HOSTNAME:-localhost}"
if [ -z "${HOME:-}" ] || [ ! -w "${HOME}" ]; then
    export HOME="${TMPDIR:-/tmp}"
fi

exec "${PYTHON_BIN}" -m mercadofacil "$@"

#!/usr/bin/env bash
# Executa um comando registrando data/hora, região e saída num arquivo de
# evidência, com número da conta, chaves e tokens mascarados.
#   uso: ./evidencia.sh <arquivo_saida> <comando...>
set -uo pipefail

destino="$1"; shift
mkdir -p "$(dirname "$destino")"

mascarar() {
    sed -E \
        -e 's/([0-9]{4})[0-9]{4}([0-9]{4})/\1****\2/g' \
        -e 's/([^0-9][0-9]{4})[0-9]{2,7}\.\.\./\1**.../g' \
        -e 's/(ASIA|AKIA)[A-Z0-9]{12,}/\1****************/g' \
        -e 's/(aws_secret_access_key|aws_session_token|SecretAccessKey|SessionToken)([" :=]+)[^" ]+/\1\2****/g'
}

{
    echo "# data/hora (local): $(date '+%Y-%m-%d %H:%M:%S %Z')  |  UTC: $(date -u '+%Y-%m-%d %H:%M:%S')"
    echo "# região AWS: ${AWS_DEFAULT_REGION:-${AWS_REGION:-us-east-1}}"
    echo "\$ $*"
    "$@" 2>&1
    codigo=$?
    echo "# código de saída: ${codigo}"
    echo "# fim: $(date '+%Y-%m-%d %H:%M:%S %Z')"
} | mascarar | tee "$destino"
exit "${codigo:-0}"

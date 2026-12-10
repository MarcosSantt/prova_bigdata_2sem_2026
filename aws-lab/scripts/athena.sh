#!/usr/bin/env bash
# Executa uma consulta no Athena, espera terminar e imprime o resultado em
# tabela, com volume escaneado e tempo de execução informados pelo Athena.
#   uso: ./athena.sh "<sql>"            (usa o workgroup e o banco do Terraform)
set -euo pipefail

WORKGROUP="${WORKGROUP:-mercadofacil-analise}"
DATABASE="${DATABASE:-mercadofacil_lake}"
SQL="$1"

ID=$(aws athena start-query-execution \
    --work-group "$WORKGROUP" \
    --query-execution-context "Database=${DATABASE}" \
    --query-string "$SQL" \
    --query QueryExecutionId --output text)

while true; do
    ESTADO=$(aws athena get-query-execution --query-execution-id "$ID" \
        --query QueryExecution.Status.State --output text)
    case "$ESTADO" in
        QUEUED|RUNNING) sleep 2 ;;
        *) break ;;
    esac
done

echo "consulta: ${SQL}"
echo "id: ${ID} | estado: ${ESTADO}"
aws athena get-query-execution --query-execution-id "$ID" --output text \
    --query 'QueryExecution.Statistics.[DataScannedInBytes,EngineExecutionTimeInMillis,TotalExecutionTimeInMillis]' |
    awk '{printf "dados escaneados: %d bytes (%.2f MB) | tempo do motor: %d ms | tempo total: %d ms\n", $1, $1/1048576, $2, $3}'

if [ "$ESTADO" != "SUCCEEDED" ]; then
    aws athena get-query-execution --query-execution-id "$ID" \
        --query QueryExecution.Status.StateChangeReason --output text
    exit 1
fi

aws athena get-query-results --query-execution-id "$ID" --max-items 200 --output json |
    python3 -c '
import json, sys
dados = json.load(sys.stdin)
linhas = [[c.get("VarCharValue", "") for c in l["Data"]] for l in dados["ResultSet"]["Rows"]]
if linhas:
    larguras = [max(len(l[i]) for l in linhas) for i in range(len(linhas[0]))]
    for n, l in enumerate(linhas):
        print(" | ".join(v.ljust(w) for v, w in zip(l, larguras)))
        if n == 0:
            print("-+-".join("-" * w for w in larguras))
'

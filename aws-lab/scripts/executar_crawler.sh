#!/usr/bin/env bash
# Executa o crawler da gold, espera terminar e lista as tabelas catalogadas.
#   uso: ./executar_crawler.sh [nome_crawler] [banco]
set -euo pipefail
CRAWLER="${1:-mercadofacil-gold-crawler}"
BANCO="${2:-mercadofacil_lake}"

aws glue start-crawler --name "$CRAWLER"
sleep 10
while [ "$(aws glue get-crawler --name "$CRAWLER" --query Crawler.State --output text)" != "READY" ]; do
    sleep 15
done
aws glue get-crawler --name "$CRAWLER" --output table \
    --query 'Crawler.{Nome:Name,Estado:State,UltimaExecucao:LastCrawl.Status,Inicio:LastCrawl.StartTime}'
aws glue get-tables --database-name "$BANCO" --output table \
    --query 'TableList[].{Tabela:Name,Local:StorageDescriptor.Location,Formato:Parameters.classification}'

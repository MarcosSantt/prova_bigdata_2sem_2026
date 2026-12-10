#!/usr/bin/env bash
# Comparação de organização física da MESMA tabela (eventos) no Athena:
#   A) JSON Lines original, sem partição (cópia de raw/events.jsonl);
#   B) Parquet da silver, particionado por ano/mes.
# Requer: terraform apply, job concluído e variável BUCKET.
set -euo pipefail
: "${BUCKET:?defina BUCKET com o nome do bucket}"
AQUI="$(cd "$(dirname "$0")" && pwd)"

# Cópia do lado do servidor: a tabela JSON precisa de um prefixo só com eventos.
aws s3 cp "s3://${BUCKET}/raw/events.jsonl" "s3://${BUCKET}/comparacao/eventos_json/events.jsonl" --only-show-errors

"$AQUI/athena.sh" "CREATE EXTERNAL TABLE IF NOT EXISTS eventos_json (
  event_id string, user_id bigint, product_id bigint, event_type string, price double, ts bigint)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://${BUCKET}/comparacao/eventos_json/'"

"$AQUI/athena.sh" "CREATE EXTERNAL TABLE IF NOT EXISTS eventos_parquet (
  event_id string, user_id bigint, product_id bigint, event_type string, price double, ts bigint,
  event_time timestamp)
PARTITIONED BY (ano int, mes int)
STORED AS PARQUET
LOCATION 's3://${BUCKET}/silver/events/'"

"$AQUI/athena.sh" "MSCK REPAIR TABLE eventos_parquet"

echo "=== Consulta 1: receita de compras em junho/2025 ==="
# 2025-06-01T00:00:00Z = 1748736000 ; 2025-07-01T00:00:00Z = 1751328000
"$AQUI/athena.sh" "SELECT COUNT(*) AS compras, ROUND(SUM(price), 2) AS receita FROM eventos_json
WHERE event_type = 'purchase' AND ts >= 1748736000 AND ts < 1751328000"
"$AQUI/athena.sh" "SELECT COUNT(*) AS compras, ROUND(SUM(price), 2) AS receita FROM eventos_parquet
WHERE event_type = 'purchase' AND ano = 2025 AND mes = 6"

echo "=== Consulta 2: receita total por tipo de evento (varredura completa) ==="
"$AQUI/athena.sh" "SELECT event_type, COUNT(*) AS eventos, ROUND(SUM(price), 2) AS valor FROM eventos_json
GROUP BY event_type ORDER BY event_type"
"$AQUI/athena.sh" "SELECT event_type, COUNT(*) AS eventos, ROUND(SUM(price), 2) AS valor FROM eventos_parquet
GROUP BY event_type ORDER BY event_type"

#!/usr/bin/env bash
# Dispara o Glue Job e espera o estado final (SUCCEEDED, FAILED, ...).
#   uso: ./executar_job.sh [nome_job] [argumentos_json_opcionais]
set -euo pipefail
JOB="${1:-mercadofacil-etl}"
ARGS="${2:-}"

if [ -n "$ARGS" ]; then
    RUN=$(aws glue start-job-run --job-name "$JOB" --arguments "$ARGS" --query JobRunId --output text)
else
    RUN=$(aws glue start-job-run --job-name "$JOB" --query JobRunId --output text)
fi
echo "job: $JOB | execução: $RUN"
while true; do
    ESTADO=$(aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --query JobRun.JobRunState --output text)
    case "$ESTADO" in
        STARTING|RUNNING|WAITING|STOPPING) sleep 30 ;;
        *) break ;;
    esac
done
aws glue get-job-run --job-name "$JOB" --run-id "$RUN" --output table \
    --query 'JobRun.{Estado:JobRunState,Inicio:StartedOn,Fim:CompletedOn,SegundosExecucao:ExecutionTime,Workers:NumberOfWorkers,Tipo:WorkerType,GlueVersion:GlueVersion,DPUSegundos:DPUSeconds}'
[ "$ESTADO" = "SUCCEEDED" ]

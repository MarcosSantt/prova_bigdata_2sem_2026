output "nome_bucket" {
  description = "Bucket do data lake"
  value       = aws_cloudformation_stack.bucket.outputs["NomeBucket"]
}

output "caminho_raw" {
  description = "Prefixo da camada raw (destino do upload)"
  value       = "s3://${aws_cloudformation_stack.bucket.outputs["NomeBucket"]}/raw/"
}

output "glue_job" {
  description = "Nome do Glue Job ETL"
  value       = aws_glue_job.etl.name
}

output "glue_crawler" {
  description = "Nome do crawler da camada gold"
  value       = aws_glue_crawler.gold.name
}

output "glue_database" {
  description = "Banco do Glue Data Catalog"
  value       = aws_glue_catalog_database.lake.name
}

output "athena_workgroup" {
  description = "Workgroup do Athena"
  value       = aws_athena_workgroup.analise.name
}

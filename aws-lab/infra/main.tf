locals {
  caminho_script = "scripts/etl_mercadofacil.py"
  s3_raw         = "s3://${var.nome_bucket}/raw"
  s3_lake        = "s3://${var.nome_bucket}"
}

# -----------------------------------------------------------------------------
# Bucket S3 privado.
# O recurso nativo aws_s3_bucket é bloqueado por uma SCP do Learner Lab. A
# alternativa é declarar o bucket num template do CloudFormation, criado pelo
# Terraform com aws_cloudformation_stack (ver aws-lab/nuvem.md).
# -----------------------------------------------------------------------------
resource "aws_cloudformation_stack" "bucket" {
  name = "${var.prefixo}-bucket"

  template_body = jsonencode({
    AWSTemplateFormatVersion = "2010-09-09"
    Description              = "Bucket privado do data lake da MercadoFacil (raw, silver, gold, quarentena)"
    Resources = {
      Lake = {
        Type           = "AWS::S3::Bucket"
        DeletionPolicy = "Delete"
        Properties = {
          BucketName = var.nome_bucket
          PublicAccessBlockConfiguration = {
            BlockPublicAcls       = true
            BlockPublicPolicy     = true
            IgnorePublicAcls      = true
            RestrictPublicBuckets = true
          }
          OwnershipControls = {
            Rules = [{ ObjectOwnership = "BucketOwnerEnforced" }]
          }
          BucketEncryption = {
            ServerSideEncryptionConfiguration = [{
              ServerSideEncryptionByDefault = { SSEAlgorithm = "AES256" }
            }]
          }
        }
      }
    }
    Outputs = {
      NomeBucket = { Value = { Ref = "Lake" } }
      ArnBucket  = { Value = { "Fn::GetAtt" = ["Lake", "Arn"] } }
    }
  })
}

# O CloudFormation não apaga bucket com objetos. Este recurso depende da stack,
# então no destroy ele é removido ANTES dela e esvazia o bucket.
resource "terraform_data" "esvaziar_bucket" {
  input = {
    bucket = aws_cloudformation_stack.bucket.outputs["NomeBucket"]
    regiao = var.regiao
  }

  provisioner "local-exec" {
    when    = destroy
    command = "aws s3 rm s3://${self.input.bucket} --recursive --region ${self.input.regiao}"
  }
}

# Script do job enviado para o próprio bucket.
resource "aws_s3_object" "script_job" {
  bucket      = aws_cloudformation_stack.bucket.outputs["NomeBucket"]
  key         = local.caminho_script
  source      = "${path.module}/../job/etl_mercadofacil.py"
  source_hash = filemd5("${path.module}/../job/etl_mercadofacil.py")

  depends_on = [terraform_data.esvaziar_bucket]
}

# -----------------------------------------------------------------------------
# Glue: banco no catálogo, job ETL e crawler da camada gold.
# -----------------------------------------------------------------------------
resource "aws_glue_catalog_database" "lake" {
  name        = "${var.prefixo}_lake"
  description = "Tabelas da camada gold da MercadoFacil, descobertas pelo crawler"
}

resource "aws_glue_job" "etl" {
  name              = "${var.prefixo}-etl"
  description       = "raw -> silver (+quarentena) -> gold"
  role_arn          = var.lab_role_arn
  glue_version      = "4.0"
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_numero_workers
  timeout           = var.glue_timeout_minutos
  max_retries       = 0

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_object.script_job.bucket}/${aws_s3_object.script_job.key}"
  }

  default_arguments = {
    "--entrada"                          = local.s3_raw
    "--saida"                            = local.s3_lake
    "--job-language"                     = "python"
    "--enable-metrics"                   = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--TempDir"                          = "s3://${var.nome_bucket}/tmp/glue/"
  }

  execution_property {
    max_concurrent_runs = 1
  }
}

resource "aws_glue_crawler" "gold" {
  name          = "${var.prefixo}-gold-crawler"
  role          = var.lab_role_arn
  database_name = aws_glue_catalog_database.lake.name
  description   = "Cataloga as tabelas da camada gold"

  s3_target {
    path = "s3://${var.nome_bucket}/gold/"
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "DEPRECATE_IN_DATABASE"
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      TableLevelConfiguration = 2
    }
  })

  depends_on = [aws_cloudformation_stack.bucket]
}

# -----------------------------------------------------------------------------
# Athena: workgroup com local de resultados no próprio bucket.
# -----------------------------------------------------------------------------
resource "aws_athena_workgroup" "analise" {
  name          = "${var.prefixo}-analise"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${var.nome_bucket}/athena-resultados/"
    }
  }

  depends_on = [terraform_data.esvaziar_bucket]
}

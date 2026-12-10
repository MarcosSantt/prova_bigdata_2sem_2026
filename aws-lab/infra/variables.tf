variable "regiao" {
  description = "Região AWS. O Learner Lab só libera us-east-1."
  type        = string
  default     = "us-east-1"

  validation {
    condition     = var.regiao == "us-east-1"
    error_message = "O AWS Academy Learner Lab exige a região us-east-1."
  }
}

variable "lab_role_arn" {
  description = "ARN da LabRole do Learner Lab (arn:aws:iam::<conta>:role/LabRole). Não criamos roles."
  type        = string

  validation {
    condition     = can(regex("^arn:aws:iam::[0-9]{12}:role/LabRole$", var.lab_role_arn))
    error_message = "Informe o ARN da LabRole no formato arn:aws:iam::<conta>:role/LabRole."
  }
}

variable "nome_bucket" {
  description = "Nome globalmente único do bucket do data lake (ex.: mercadofacil-<ra>-lake)."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.nome_bucket))
    error_message = "Nome de bucket S3 inválido."
  }
}

variable "prefixo" {
  description = "Prefixo dos nomes dos recursos do Glue e do Athena."
  type        = string
  default     = "mercadofacil"
}

variable "glue_worker_type" {
  description = "Tipo de worker do Glue Job."
  type        = string
  default     = "G.1X"
}

variable "glue_numero_workers" {
  description = "Número de workers do Glue Job (inclui o driver)."
  type        = number
  default     = 4
}

variable "glue_timeout_minutos" {
  description = "Tempo máximo de execução do job, em minutos."
  type        = number
  default     = 30
}

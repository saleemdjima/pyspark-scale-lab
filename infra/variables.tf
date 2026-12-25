variable "region" {
  description = "Région AWS unique pour S3 + Glue + Athena"
  type        = string
  default     = "eu-central-1"
}

variable "project" {
  description = "Préfixe de nommage des ressources"
  type        = string
  default     = "market-lab"
}
variable "aws_account_id" {
  description = "Only account Terraform is allowed to touch (set in terraform.tfvars)"
  type        = string
}

variable "alert_email" {
  description = "Where budget alerts are sent (set in terraform.tfvars)"
  type        = string
}

variable "budget_thresholds_usd" {
  description = "Monthly actual-spend levels that trigger an e-mail"
  type        = list(number)
  default     = [50, 100, 150]
}

variable "replica_region" {
  description = "Disaster-recovery region for replicated data"
  type        = string
  default     = "eu-west-1"
}

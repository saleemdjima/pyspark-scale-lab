variable "region" {
  type    = string
  default = "eu-central-1"
}

variable "aws_account_id" {
  type        = string
  description = "Terraform refuses to run against any other account."
}

variable "project" {
  type    = string
  default = "market-lab"
}

variable "image_tag" {
  type        = string
  default     = ""
  description = "Tag printed by scripts/publish_dashboard.sh. Empty: only the ECR repository is created, to push the first image."
}

variable "memory_mb" {
  type        = number
  default     = 1024
  description = "The app holds about 500 MB once the extract is loaded; Lambda CPU also grows with memory."
}

variable "max_concurrency" {
  type        = number
  default     = 10
  description = "Reserved concurrency: at most this many instances at once, a hard cap on cost under a traffic spike."
}

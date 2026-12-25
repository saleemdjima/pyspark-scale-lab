# infra/versions.tf — versions, remote state, provider
terraform {
  required_version = ">= 1.10" # use_lockfile (native S3 locking) needs 1.10+
  required_providers {
    aws    = { source = "hashicorp/aws", version = "~> 5.0" }
    random = { source = "hashicorp/random", version = "~> 3.0" }
  }

  # State lives in S3, not on a laptop. The bucket is created once by
  # scripts/bootstrap_state.sh (Terraform cannot create its own backend).
  # Values are passed at init time: terraform init -backend-config=backend.hcl
  backend "s3" {
    key          = "pyspark-scale-lab/terraform.tfstate"
    encrypt      = true
    use_lockfile = true # writes terraform.tfstate.tflock next to the state
  }
}

provider "aws" {
  region = var.region

  # Refuse to plan/apply if the CLI is logged into another account.
  allowed_account_ids = [var.aws_account_id]

  default_tags {
    tags = { project = var.project }
  }
}

# Second provider for the disaster-recovery region, with the same account guard and tags. 
provider "aws" {
  alias               = "replica"
  region              = var.replica_region
  allowed_account_ids = [var.aws_account_id]

  default_tags {
    tags = { project = var.project }
  }
}

output "repository_url" {
  value = aws_ecr_repository.dashboard.repository_url
}

output "url" {
  value = one(aws_lambda_function_url.dashboard[*].function_url)
}

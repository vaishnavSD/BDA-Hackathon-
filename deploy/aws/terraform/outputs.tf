output "data_lake_bucket" {
  description = "Private S3 bucket for Bronze, Silver, Gold, and Spark checkpoints."
  value       = aws_s3_bucket.lake.bucket
}

output "data_lake_arn" {
  value = aws_s3_bucket.lake.arn
}

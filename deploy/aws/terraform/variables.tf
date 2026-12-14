variable "aws_region" {
  description = "AWS region for FactoryPulse data-lake resources."
  type        = string
}

variable "project_name" {
  description = "Lowercase project prefix used in AWS resource names."
  type        = string
  default     = "factorypulse"
}

variable "noncurrent_expiration_days" {
  description = "Retention window for replaced object versions; review against policy."
  type        = number
  default     = 365
}

variable "tags" {
  description = "Additional tags applied to managed resources."
  type        = map(string)
  default     = {}
}

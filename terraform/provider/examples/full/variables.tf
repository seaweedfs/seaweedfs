variable "seaweedfs_endpoint" {
  type        = string
  description = "SeaweedFS S3/IAM endpoint."
}

variable "seaweedfs_region" {
  type        = string
  description = "AWS SigV4 signing region."
  default     = "us-east-1"
}

variable "admin_access_key" {
  type      = string
  sensitive = true
}

variable "admin_secret_key" {
  type      = string
  sensitive = true
}

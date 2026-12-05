terraform {
  required_version = ">= 1.6.0"
  required_providers {
    seaweedfs = {
      source  = "seaweedfs/seaweedfs"
      version = ">= 0.1.0"
    }
  }
}

provider "seaweedfs" {
  endpoint   = var.seaweedfs_endpoint
  region     = var.seaweedfs_region
  access_key = var.admin_access_key
  secret_key = var.admin_secret_key
}

resource "seaweedfs_bucket" "smoke" {
  bucket = "terraform-provider-smoke"
  tags = {
    environment = "local"
    managed-by  = "terraform"
  }
}

resource "seaweedfs_iam_user" "smoke" {
  name = "terraform-provider-smoke"
  path = "/terraform/"
}

resource "seaweedfs_iam_access_key" "smoke" {
  user_name = seaweedfs_iam_user.smoke.name
}

resource "seaweedfs_iam_user_policy" "smoke" {
  user_name = seaweedfs_iam_user.smoke.name
  name      = "S3SmokePolicy"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:*"]
      Resource = ["arn:aws:s3:::terraform-provider-smoke", "arn:aws:s3:::terraform-provider-smoke/*"]
    }]
  })
}

resource "seaweedfs_table_bucket" "lake" {
  name   = "terraform-provider-smoke-lake"
  format = "ICEBERG"
  tags = {
    environment = "local"
    managed-by  = "terraform"
  }
}

resource "seaweedfs_table_bucket_maintenance_configuration" "cleanup" {
  table_bucket_arn  = seaweedfs_table_bucket.lake.arn
  status            = "enabled"
  unreferenced_days = 30
}

resource "seaweedfs_table_namespace" "analytics" {
  table_bucket_arn = seaweedfs_table_bucket.lake.arn
  namespace        = "analytics"
}

resource "seaweedfs_table" "orders" {
  table_bucket_arn = seaweedfs_table_bucket.lake.arn
  namespace        = seaweedfs_table_namespace.analytics.namespace
  name             = "orders"
  format           = "ICEBERG"
  metadata = jsonencode({
    iceberg = {
      schema = {
        fields = [
          {
            name     = "order_id"
            type     = "long"
            required = true
          }
        ]
      }
    }
  })
}

resource "seaweedfs_table_maintenance_configuration" "compaction" {
  table_bucket_arn    = seaweedfs_table_bucket.lake.arn
  namespace           = seaweedfs_table_namespace.analytics.namespace
  name                = seaweedfs_table.orders.name
  type                = "icebergCompaction"
  status              = "enabled"
  strategy            = "binpack"
  target_file_size_mb = 512
}

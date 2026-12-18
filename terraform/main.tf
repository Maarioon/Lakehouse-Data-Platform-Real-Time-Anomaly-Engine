provider "aws" {
  region = "us-east-1"
}

data "aws_caller_identity" "me" {}

locals {
  layers = toset(["bronze", "silver", "gold"])
}

resource "aws_s3_bucket" "lake" {
  for_each = local.layers
  bucket   = "lakehouse-${each.key}-${data.aws_caller_identity.me.account_id}"
}

resource "aws_s3_bucket_public_access_block" "lake" {
  for_each                = local.layers
  bucket                  = aws_s3_bucket.lake[each.key].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_kinesis_stream" "events" {
  name             = "events"
  retention_period = 24
  stream_mode_details {
    stream_mode = "ON_DEMAND"
  }
}

resource "aws_glue_catalog_database" "lake" {
  name = "lakehouse"
}

resource "aws_athena_workgroup" "analytics" {
  name = "analytics"
  configuration {
    enforce_workgroup_configuration = true
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake["gold"].bucket}/athena-results/"
    }
  }
}

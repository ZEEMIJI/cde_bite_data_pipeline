resource "aws_s3_bucket" "cdebite_raw" {
  bucket = "cdebite-raw-dev-zainabolaoye"

  tags = {
    Team        = "Data Team"
    Environment = "Dev"

  }
}

resource "aws_s3_bucket_versioning" "cdebite_bucket" {
  bucket = aws_s3_bucket.cdebite_raw.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket" "cdebite_raw_prod" {
  bucket = "cdebite-raw-prod-zainabolaoye"

  tags = {
    Team        = "Data Team"
    Environment = "Prod"
  }
}

resource "aws_s3_bucket_versioning" "cdebite_bucket_prod" {
  bucket = aws_s3_bucket.cdebite_raw_prod.id

  versioning_configuration {
    status = "Enabled"
  }
}


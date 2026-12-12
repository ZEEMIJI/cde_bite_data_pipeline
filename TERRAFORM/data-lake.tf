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


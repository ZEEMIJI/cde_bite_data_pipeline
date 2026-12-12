# state.tf
terraform {
  backend "s3" {
    bucket       = "cdebite-tfstate-zainabolaoye"
    key          = "capstone/terraform.tfstate"
    use_lockfile = true #use lock file is set to true so that 1 person is allowed to apply to the stat file at a time so as not to corrupt the file.
    region       = "us-east-1"
  }
}

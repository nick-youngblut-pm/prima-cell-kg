# Separate root. Keep its state outside the bucket it owns.
terraform {
  required_version = "= 1.17.3"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "= 8.12.0"
    }
  }
  backend "local" {}
}

variable "bucket" {
  type = object({
    name           = string
    project        = string
    project_number = string
    region         = string
    created        = string
    labels         = map(string)
  })
}

provider "google" {
  project                         = var.bucket.project
  region                          = var.bucket.region
  add_terraform_attribution_label = false
}

import {
  to = google_storage_bucket.state
  id = var.bucket.name
}

resource "google_storage_bucket" "state" {
  name                        = var.bucket.name
  project                     = var.bucket.project
  location                    = upper(var.bucket.region)
  labels                      = var.bucket.labels
  storage_class               = "STANDARD"
  force_destroy               = false
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"

  versioning {
    enabled = true
  }
  soft_delete_policy {
    retention_duration_seconds = 604800
  }
  lifecycle {
    prevent_destroy = true
    postcondition {
      condition     = tostring(self.project_number) == var.bucket.project_number && self.time_created == var.bucket.created
      error_message = "Verify the project number and original bucket creation time."
    }
  }
}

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
  validation {
    condition = (
      can(regex("^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$", var.bucket.name)) &&
      can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.bucket.project)) &&
      can(regex("^[a-z]+-[a-z]+[0-9]+$", var.bucket.region)) &&
      can(regex("^[0-9]+$", var.bucket.project_number)) &&
      can(timecmp(var.bucket.created, var.bucket.created))
    )
    error_message = "Check the dedicated bucket name, project ID, region, numeric project number and RFC 3339 creation time."
  }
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
      condition     = coalesce(self.effective_labels, tomap({})) == var.bucket.labels
      error_message = "The complete set of observed bucket labels must match the independent inventory."
    }
    postcondition {
      condition     = tostring(self.project_number) == var.bucket.project_number && timecmp(self.time_created, var.bucket.created) == 0
      error_message = "Verify the project number and original bucket creation time."
    }
  }
}

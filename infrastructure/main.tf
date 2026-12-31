variable "development" {
  description = "Private configuration for the existing dedicated development resources."
  type = object({
    project                = string
    region                 = string
    network                = string
    network_description    = string
    subnet                 = string
    subnet_description     = string
    client_cidr            = string
    reservation            = string
    range_description      = string
    service_cidr           = string
    instance               = string
    zone                   = string
    registry               = string
    repository_description = string
  })
  validation {
    condition = (
      can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.development.project)) &&
      can(regex("^[a-z]+-[a-z]+[0-9]+$", var.development.region)) &&
      startswith(var.development.zone, "${var.development.region}-") &&
      alltrue([for name in [
        var.development.network, var.development.subnet, var.development.reservation,
        var.development.instance, var.development.registry
      ] : can(regex("^[a-z][a-z0-9-]{0,61}[a-z0-9]$", name))])
    )
    error_message = "Supply an explicit project, matching location and dedicated resource names."
  }
}

locals {
  dev     = var.development
  project = "projects/${local.dev.project}"
  network = "${local.project}/global/networks/${local.dev.network}"
  service = "servicenetworking.googleapis.com"
}

provider "google" {
  project                         = local.dev.project
  region                          = local.dev.region
  add_terraform_attribution_label = false
}

resource "google_compute_network" "private" {
  name                    = local.dev.network
  description             = local.dev.network_description
  auto_create_subnetworks = false
  routing_mode            = "REGIONAL"
  lifecycle { prevent_destroy = true }
}

resource "google_compute_subnetwork" "clients" {
  name                     = local.dev.subnet
  description              = local.dev.subnet_description
  network                  = google_compute_network.private.id
  region                   = local.dev.region
  ip_cidr_range            = local.dev.client_cidr
  private_ip_google_access = true
  lifecycle { prevent_destroy = true }
}

resource "google_compute_global_address" "allocation" {
  name          = local.dev.reservation
  description   = local.dev.range_description
  address_type  = "INTERNAL"
  purpose       = "VPC_PEERING"
  address       = cidrhost(local.dev.service_cidr, 0)
  prefix_length = tonumber(split("/", local.dev.service_cidr)[1])
  network       = google_compute_network.private.id
  lifecycle { prevent_destroy = true }
}

resource "google_service_networking_connection" "sql" {
  network                 = google_compute_network.private.id
  service                 = local.service
  reserved_peering_ranges = [google_compute_global_address.allocation.name]
  lifecycle { prevent_destroy = true }
}

resource "google_sql_database_instance" "development" {
  name                = local.dev.instance
  region              = local.dev.region
  database_version    = "POSTGRES_16"
  deletion_protection = true
  depends_on          = [google_service_networking_connection.sql]
  settings {
    tier                        = "db-custom-1-4096"
    edition                     = "ENTERPRISE"
    availability_type           = "ZONAL"
    disk_type                   = "PD_SSD"
    disk_size                   = 20
    disk_autoresize             = false
    deletion_protection_enabled = true
    connector_enforcement       = "REQUIRED"
    enable_dataplex_integration = true
    location_preference { zone = local.dev.zone }
    database_flags {
      name  = "cloudsql.iam_authentication"
      value = "on"
    }
    ip_configuration {
      ipv4_enabled    = false
      ssl_mode        = "ENCRYPTED_ONLY"
      private_network = google_compute_network.private.id
    }
    backup_configuration {
      enabled                        = true
      start_time                     = "04:00"
      location                       = local.dev.region
      point_in_time_recovery_enabled = true
      transaction_log_retention_days = 7
      backup_retention_settings {
        retained_backups = 7
        retention_unit   = "COUNT"
      }
    }
  }
  lifecycle { prevent_destroy = true }
}

resource "google_artifact_registry_repository" "images" {
  repository_id = local.dev.registry
  location      = local.dev.region
  description   = local.dev.repository_description
  format        = "DOCKER"
  mode          = "STANDARD_REPOSITORY"
  docker_config { immutable_tags = true }
  lifecycle { prevent_destroy = true }
}

import {
  to = google_compute_network.private
  id = local.network
}
import {
  to = google_compute_subnetwork.clients
  id = "${local.project}/regions/${local.dev.region}/subnetworks/${local.dev.subnet}"
}
import {
  to = google_compute_global_address.allocation
  id = "${local.project}/global/addresses/${local.dev.reservation}"
}
import {
  to = google_service_networking_connection.sql
  id = "${local.network}:${local.service}"
}
import {
  to = google_sql_database_instance.development
  id = "${local.project}/instances/${local.dev.instance}"
}
import {
  to = google_artifact_registry_repository.images
  id = "${local.project}/locations/${local.dev.region}/repositories/${local.dev.registry}"
}

resource "google_service_account" "streaming_analytics" {
  account_id   = "streaming-analytics-sa"
  display_name = "Streaming Analytics Service Account"
  description  = "Service account for streaming analytics workloads"
}

resource "google_project_iam_member" "storage_admin" {
  project = var.project_id
  role    = "roles/storage.objectAdmin"
  member  = "serviceAccount:${google_service_account.streaming_analytics.email}"
}

resource "google_project_iam_member" "bigquery_admin" {
  project = var.project_id
  role    = "roles/bigquery.admin"
  member  = "serviceAccount:${google_service_account.streaming_analytics.email}"
}

resource "google_project_iam_member" "logging_writer" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.streaming_analytics.email}"
}

resource "google_project_iam_member" "monitoring_writer" {
  project = var.project_id
  role    = "roles/monitoring.metricWriter"
  member  = "serviceAccount:${google_service_account.streaming_analytics.email}"
}

resource "google_storage_bucket" "data_lake" {
  name          = "${var.project_id}-streaming-data-lake"
  location      = var.region
  force_destroy = var.environment == "dev"

  versioning {
    enabled = true
  }

  lifecycle_rule {
    condition {
      age = 365
    }
    action {
      type = "Delete"
    }
  }

  uniform_bucket_level_access = true

  labels = {
    environment = var.environment
    purpose     = "data-lake"
    managed-by  = "terraform"
  }
}

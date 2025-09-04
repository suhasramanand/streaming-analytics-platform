output "cluster_name" {
  description = "The name of the GKE cluster"
  value       = google_container_cluster.primary.name
}

output "cluster_location" {
  description = "The location of the GKE cluster"
  value       = google_container_cluster.primary.location
}

output "cluster_endpoint" {
  description = "The IP address of the cluster master"
  value       = google_container_cluster.primary.endpoint
  sensitive   = true
}

output "cluster_ca_certificate" {
  description = "The cluster CA certificate (base64 encoded)"
  value       = google_container_cluster.primary.master_auth[0].cluster_ca_certificate
  sensitive   = true
}

output "kubeconfig" {
  description = "kubeconfig configuration"
  value       = <<KUBECONFIG
apiVersion: v1
kind: Config
clusters:
- name: ${google_container_cluster.primary.name}
  cluster:
    server: https://${google_container_cluster.primary.endpoint}
    certificate-authority-data: ${google_container_cluster.primary.master_auth[0].cluster_ca_certificate}
contexts:
- name: ${google_container_cluster.primary.name}
  context:
    cluster: ${google_container_cluster.primary.name}
    user: ${google_container_cluster.primary.name}
current-context: ${google_container_cluster.primary.name}
users:
- name: ${google_container_cluster.primary.name}
  user:
    auth-provider:
      name: gcp
KUBECONFIG
  sensitive   = true
}

output "service_account_email" {
  description = "The email of the streaming analytics service account"
  value       = google_service_account.streaming_analytics.email
}

output "data_lake_bucket" {
  description = "The name of the data lake bucket"
  value       = google_storage_bucket.data_lake.name
}

output "network" {
  description = "The name of the VPC network"
  value       = google_compute_network.vpc.name
}

output "subnet" {
  description = "The name of the subnet"
  value       = google_compute_subnetwork.subnet.name
}

output "project_id" {
  description = "The project ID"
  value       = var.project_id
}

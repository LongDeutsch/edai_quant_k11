output "bucket_name" {
  description = "Name of the GCS lakehouse bucket"
  value       = google_storage_bucket.lakehouse.name
}

output "bucket_url" {
  description = "GCS URI of the lakehouse bucket"
  value       = google_storage_bucket.lakehouse.url
}

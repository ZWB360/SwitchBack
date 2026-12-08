# Values printed after `terraform apply` (and by `terraform output`). The
# first three go into .env; none of them are secrets.

output "storage_account_url" {
  description = "RQ_BACKUP_AZURE_ACCOUNT_URL"
  value       = trimsuffix(azurerm_storage_account.backups.primary_blob_endpoint, "/")
}

output "backup_tenant_id" {
  description = "RQ_BACKUP_AZURE_TENANT_ID"
  value       = data.azuread_client_config.current.tenant_id
}

output "backup_client_id" {
  description = "RQ_BACKUP_AZURE_CLIENT_ID"
  value       = azuread_application.backup.client_id
}

output "certificate_expires" {
  description = "Rotate with `ridequeues backup-certificate --force` and `terraform apply` before this date."
  value       = try(local.certificate.not_after, null)
}

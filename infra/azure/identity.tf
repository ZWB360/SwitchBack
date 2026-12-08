# The unattended backup identity: a service principal that logs in with a
# certificate instead of a person's MFA-protected sign-in.
#
# In Entra ID an *application* is the definition (name, credentials) and a
# *service principal* is its usable identity in this tenant. Roles are granted
# to the service principal.

resource "azuread_application" "backup" {
  display_name = "ridequeues-backup"
  owners       = [data.azuread_client_config.current.object_id]
}

resource "azuread_service_principal" "backup" {
  client_id = azuread_application.backup.client_id
  owners    = [data.azuread_client_config.current.object_id]
}

# Only the PUBLIC certificate is uploaded. The backup job proves its identity
# by signing a token request with the matching private key, which stays in
# %USERPROFILE%\.ridequeues\backup-sp.pem on this PC.
resource "azuread_application_certificate" "backup" {
  application_id = azuread_application.backup.id
  type           = "AsymmetricX509Cert"
  encoding       = "pem"
  value          = try(file(local.certificate_crt), "")
  start_date     = try(local.certificate.not_before, null)
  end_date       = try(local.certificate.not_after, null)

  # Checked during `plan`: fail early, with instructions, if the certificate
  # files are missing, rather than sending an empty certificate to Azure.
  lifecycle {
    precondition {
      condition     = fileexists(local.certificate_crt) && local.certificate != null
      error_message = "Backup certificate not found in ${local.certificate_dir}. Run `uv run ridequeues backup-certificate` first."
    }
  }
}

# Least privilege: blob read/write on the `backups` container only, not the
# whole storage account and nothing else in the subscription.
resource "azurerm_role_assignment" "backup" {
  scope                = azurerm_storage_container.backups.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azuread_service_principal.backup.object_id
  principal_type       = "ServicePrincipal"
}

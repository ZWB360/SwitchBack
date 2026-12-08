# Shared lookups and the resource group that contains everything else.

# `data` blocks READ existing information; they never create anything.
data "azurerm_client_config" "current" {} # who you are signed in as (object ID)
data "azurerm_subscription" "current" {}  # the RideLens subscription
data "azuread_client_config" "current" {} # your tenant and Entra identity

locals {
  # Written by `ridequeues backup-certificate`. Only the public certificate and
  # its validity dates are read here; the private key (backup-sp.pem) is never
  # read by Terraform, so it cannot end up in Terraform state.
  certificate_dir  = pathexpand(var.backup_certificate_dir)
  certificate_crt  = "${local.certificate_dir}/backup-sp.crt"
  certificate_json = "${local.certificate_dir}/backup-sp.json"

  # try() returns null instead of failing when the files do not exist yet, so
  # `terraform console` and `terraform validate` work before the certificate is
  # created. A precondition in identity.tf stops `plan` with a clear message.
  certificate = try(jsondecode(file(local.certificate_json)), null)
}

# A resource group is a folder for Azure resources. Deleting it deletes
# everything inside, which is also what `terraform destroy` does.
resource "azurerm_resource_group" "main" {
  name     = "rg-ridequeues"
  location = var.location
}

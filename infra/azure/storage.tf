# Where backup archives live, and how their cost is kept low.

# Storage account names are global DNS names (<name>.blob.core.windows.net),
# so a random suffix avoids collisions with other Azure customers. The value
# is generated once and remembered in state; it does not change on each apply.
resource "random_string" "suffix" {
  length  = 6
  upper   = false
  special = false
}

resource "azurerm_storage_account" "backups" {
  name                = "${var.name_prefix}${random_string.suffix.result}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location

  account_kind             = "StorageV2"
  account_tier             = "Standard"
  account_replication_type = "LRS" # 3 copies in one datacenter: cheapest tier
  access_tier              = "Hot" # default for new blobs; lifecycle rules move evidence down

  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = true
  allow_nested_items_to_be_public = false # no container can ever be made public

  blob_properties {
    # Deleted blobs and containers are recoverable for 14 days. This protects
    # against a pruning bug or a mistaken delete.
    delete_retention_policy {
      days = 14
    }
    container_delete_retention_policy {
      days = 14
    }
  }
}

resource "azurerm_storage_container" "backups" {
  name                  = "backups"
  storage_account_id    = azurerm_storage_account.backups.id
  container_access_type = "private"
}

# Evidence archives are written once and rarely read, so move them to cheaper
# tiers: Cool after 30 days, Cold after 90. Nothing is deleted by age. State
# snapshots stay Hot and are pruned by count in application code, which avoids
# Cool/Cold early-deletion charges.
resource "azurerm_storage_management_policy" "tiering" {
  storage_account_id = azurerm_storage_account.backups.id

  rule {
    name    = "evidence-tiering"
    enabled = true

    filters {
      prefix_match = ["backups/evidence/"] # "<container>/<blob name prefix>"
      blob_types   = ["blockBlob"]
    }

    actions {
      base_blob {
        tier_to_cool_after_days_since_modification_greater_than = 30
        tier_to_cold_after_days_since_modification_greater_than = 90
      }
    }
  }
}

# You (the signed-in user) can read and write blobs: for restores, inspection
# with `az storage blob list --auth-mode login`, and Azure Storage Explorer.
# Owning the subscription is not enough: reading blob *data* needs a data role.
resource "azurerm_role_assignment" "operator" {
  scope                = azurerm_storage_account.backups.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.current.object_id
  principal_type       = "User"
}

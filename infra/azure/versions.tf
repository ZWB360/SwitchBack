# Which Terraform and which providers this configuration needs.
#
# A provider is a plugin that translates Terraform resources into API calls.
# `terraform init` downloads the versions allowed here and records the exact
# versions and checksums in .terraform.lock.hcl (committed, like uv.lock).

terraform {
  required_version = ">= 1.9"

  required_providers {
    # Azure Resource Manager: resource groups, storage, role assignments, budgets.
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0" # any 4.x release, never 5.0 (major versions can break)
    }
    # Microsoft Entra ID (formerly Azure AD): the backup application identity.
    azuread = {
      source  = "hashicorp/azuread"
      version = "~> 3.0"
    }
    # Random values, used for a globally unique storage account name.
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }
}

# No credentials here. The subscription comes from the ARM_SUBSCRIPTION_ID
# environment variable and sign-in comes from your `az login` session.
provider "azurerm" {
  features {}

  # Only auto-register the core Azure resource providers instead of dozens.
  # Microsoft.Storage was registered manually during setup.
  resource_provider_registrations = "core"
}

# Uses the same `az login` session and tenant.
provider "azuread" {}

# Inputs. Values come from defaults, terraform.tfvars (gitignored), or
# `-var name=value` on the command line, in increasing priority.

variable "location" {
  description = "Azure region for the backup storage."
  type        = string
  default     = "westus2"
}

variable "name_prefix" {
  description = "Storage account name prefix; a random 6-character suffix is appended."
  type        = string
  default     = "ridequeues"

  # Storage account names must be 3-24 lowercase letters and digits, and unique
  # across all of Azure. Prefix (max 18) + suffix (6) stays within 24.
  validation {
    condition     = can(regex("^[a-z0-9]{3,18}$", var.name_prefix))
    error_message = "Use 3-18 lowercase letters and digits."
  }
}

variable "alert_email" {
  description = "Email address for budget alerts."
  type        = string
  # No default: Terraform refuses to plan until you supply it (terraform.tfvars).
}

variable "monthly_budget" {
  description = "Monthly subscription budget in the billing currency."
  type        = number
  default     = 5
}

variable "backup_certificate_dir" {
  description = "Directory holding backup-sp.crt and backup-sp.json from `ridequeues backup-certificate`."
  type        = string
  default     = "~/.ridequeues"
}

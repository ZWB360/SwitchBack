# Azure and Terraform setup

This guide takes a Windows PC with no Azure account and no Terraform experience
to a working off-site backup target for RideQueues. It supports the
[incremental backup walkthrough](backup_walkthrough.md).

**Parts 1–3 can be done now.** Part 4 needs the `infra/azure/` Terraform files,
which are created during implementation. Nothing here is required for the demo,
the tests, or local-only backups.

## What you are setting up

| Item | What it is | Why this project needs it |
| --- | --- | --- |
| Azure account + subscription | Microsoft's cloud. A *subscription* is the billing container that resources live in | Holds the backup storage |
| Storage account + container | Azure's object storage; a *container* is like a bucket or top-level folder | Where backup archives are uploaded |
| Azure CLI (`az`) | Command-line tool for Azure | Signs you in; Terraform and the Python SDK reuse that sign-in |
| Terraform | Tool that creates cloud resources from text files ("infrastructure as code") | Creates the storage account reproducibly, and later Databricks |
| Azurite | Microsoft's local Azure Storage emulator | Lets tests exercise real Azure code with no account and no cost |

## Expected cost

About **$0.10–$2 per month**, rising slowly as evidence accumulates: storage
around $0.01–0.02/GB-month, less after archives move to the Cool and Cold tiers,
and roughly 30 uploads per month. Terraform creates a **$5/month budget alert**
so you get an email long before anything surprising happens. A budget alert
warns; it does not stop spending.

## Part 1: Create an Azure account

1. Go to <https://azure.microsoft.com/free> and choose **Start free**. Sign in
   with a personal Microsoft account (Outlook/Hotmail/Xbox) or create one.
2. Verify with a phone number and a credit or debit card. The card check is
   identity verification; the free account does not bill it.
3. The free account gives **$200 of credit for 30 days**, plus some services free
   for 12 months and some always free. After 30 days, paid services are disabled
   unless you **upgrade to pay-as-you-go**.
4. **Upgrade to pay-as-you-go** (portal → *Subscriptions* → your subscription →
   *Upgrade*), either now or before day 30. Backups must keep running after the
   trial. Upgrading keeps the 12-month and always-free allowances and any
   remaining credit until day 30.
5. **Turn on multi-factor authentication** for the Microsoft account
   (<https://account.microsoft.com/security>). This account can spend money.

The creator of a subscription is its *Owner*, which is the permission Terraform
needs to create resources and grant access roles.

## Part 2: Install the tools

Run in PowerShell. `winget` is already on this PC.

```powershell
winget install --id Microsoft.AzureCLI -e
winget install --id Hashicorp.Terraform -e
npm install -g azurite          # Node 24 is already installed
```

Close and reopen the terminal (and VS Code) so the new commands are on `PATH`,
then check:

```powershell
az version
terraform -version              # expect 1.9 or newer
azurite --version
```

Recommended VS Code extensions:

- **HashiCorp Terraform** (`hashicorp.terraform`): syntax, formatting, docs on hover.
- **Azure Storage** (`ms-azuretools.vscode-azurestorage`), optional: browse the
  uploaded backups visually.

## Part 3: Sign in and select the subscription

Azure requires multi-factor authentication for CLI sign-in. Name your tenant
(directory) so the MFA prompt happens during login. Find the tenant ID in the
portal under **Microsoft Entra ID → Overview**, or in the message a plain
`az login` prints.

```powershell
az login --tenant <TENANT_ID>   # add --use-device-code if no sign-in window appears
az account list -o table        # expect one subscription with IsDefault = True
az account show --query "{name:name, id:id, user:user.name}" -o table
```

Terraform's Azure provider (azurerm v4) needs the subscription ID. Store it as a
user environment variable, not in a file:

```powershell
$id = az account show --query id -o tsv
[Environment]::SetEnvironmentVariable("ARM_SUBSCRIPTION_ID", $id, "User")
$env:ARM_SUBSCRIPTION_ID = $id  # current terminal too
```

Register the storage resource provider once. This is harmless if it is already
registered:

```powershell
az provider register --namespace Microsoft.Storage
```

`az login` sessions expire after a period of inactivity. If backups later report
an authentication error, run `az login` again.

## Terraform in ten minutes

For a file-by-file explanation of this project's configuration (what each
resource is, why it exists, security model, and hands-on exercises), read the
[Terraform walkthrough](../infra/azure/README.md).

Terraform reads `.tf` files that *declare* what should exist, compares that with
what does exist, and makes the difference.

| Concept | Meaning | In this project |
| --- | --- | --- |
| Provider | Plugin that talks to a platform | `azurerm` (Azure), `random` (name suffix) |
| Resource | Something to create | Resource group, storage account, container, role, budget |
| Variable | An input | Location, name prefix, budget amount, alert email |
| Output | A value printed after apply | The storage account URL for `.env` |
| State (`terraform.tfstate`) | Terraform's record of what it created | Local and **gitignored**; it can contain sensitive values |
| Lock file (`.terraform.lock.hcl`) | Pins provider versions | **Committed**, like `uv.lock` |

The workflow is always the same four commands:

```powershell
terraform init       # download providers (first time, or after provider changes)
terraform plan       # preview: what will be created, changed, destroyed
terraform apply      # show the plan again, type "yes" to make it happen
terraform destroy    # delete everything this configuration created
```

Read every `plan` before typing `yes`. Look for anything marked `destroy` or
`-/+` (replace). **`terraform destroy` deletes the storage account and every
backup in it.**

Do not commit `terraform.tfstate*`, `.terraform/`, or `*.tfvars`; `.gitignore`
covers them. If you lose the state file the resources keep existing, but
Terraform no longer knows it manages them. Keep a copy of the state file, or
re-import.

## Part 4: Create the backup storage

Install the Azure extra and create the backup identity's certificate. The
private key stays in your user profile, outside the repository and outside
Terraform state:

```powershell
uv sync --frozen --extra azure
uv run ridequeues backup-certificate     # writes %USERPROFILE%\.ridequeues\backup-sp.*
```

Keep the extra installed on the machine that runs backups: always sync with
`uv sync --frozen --extra azure` (add `--extra spark` if you use Spark). A plain
`uv sync --frozen` performs an exact sync and removes both the Azure packages
and anything else not in the lockfile.

Create `infra/azure/terraform.tfvars` (gitignored) with your alert address, saved
as UTF-8 without a byte-order mark (VS Code's default):

```hcl
alert_email = "you@example.com"
```

Then:

```powershell
terraform -chdir=infra/azure init
terraform -chdir=infra/azure plan -out=backup.tfplan
terraform -chdir=infra/azure apply backup.tfplan
terraform -chdir=infra/azure output
```

The plan should create 11 resources and destroy none. Copy the outputs
into `.env`:

```dotenv
RQ_BACKUP_AZURE_ACCOUNT_URL=<storage_account_url>
RQ_BACKUP_AZURE_TENANT_ID=<backup_tenant_id>
RQ_BACKUP_AZURE_CLIENT_ID=<backup_client_id>
RQ_BACKUP_AZURE_CLIENT_CERTIFICATE_PATH=C:\Users\<you>\.ridequeues\backup-sp.pem
```

Check your own access (the account name is the part of the URL before
`.blob.core.windows.net`):

```powershell
az storage blob list --account-name <account> --container-name backups --auth-mode login -o table
```

An empty list with no error means access works. **New role assignments can take
several minutes to take effect**; an `AuthorizationPermissionMismatch` error
right after `apply` usually clears within about ten minutes. Then follow the
backup rollout steps in [operations](operations.md) and the
[backup walkthrough](backup_walkthrough.md).

To rotate the certificate before `certificate_expires`:

```powershell
uv run ridequeues backup-certificate --force
terraform -chdir=infra/azure apply
```

## Azurite for tests

Integration tests marked `azure` expect Azurite on its default port:

```powershell
azurite --silent --location $env:TEMP\azurite    # leave running in its own terminal
uv run pytest -m azure
```

GitHub Actions runs Azurite as a service container, so CI needs no account.

## Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| `az` or `terraform` not recognized | Terminal opened before install | Reopen the terminal or VS Code |
| `AADSTS50076` … must use multi-factor authentication, then `No subscriptions found` | Plain `az login` could not show the MFA prompt for the tenant | Enable two-step verification on the account, then `az login --tenant <TENANT_ID>` |
| Portal shows no subscriptions | Free-account sign-up not finished | Complete sign-up at <https://azure.microsoft.com/free> |
| `subscription ID could not be determined` | `ARM_SUBSCRIPTION_ID` missing | Repeat Part 3 |
| `StorageAccountAlreadyTaken` | Another Azure customer owns that name | Set a different `name_prefix` variable and run `apply` again |
| `AuthorizationPermissionMismatch` | Role not yet active, or wrong account signed in | Wait ten minutes; check `az account show` |
| Backups show `pending_uploads` | Offline or expired sign-in | `az login`; the next run retries automatically |
| Budget email | Spend passed a threshold | Check *Cost Management → Cost analysis* in the portal |

# Azure backup infrastructure: a Terraform walkthrough

This folder describes, as code, everything RideQueues needs in Azure to keep an
off-site copy of its backups. Terraform reads these files, compares them with
what exists in your Azure subscription, and creates or changes resources to
match.

Read this top to bottom once. It explains **what** each piece is, **why** it
exists, and **how** Terraform turns the files into real resources. Account setup
is in [Azure setup](../../docs/azure_setup.md), and the backup architecture is
covered in the [backup walkthrough](../../docs/backup_walkthrough.md).

**Status (2026-09-27):** applied during the module 1 rollout. It manages
storage account `ridequeues<suffix>` and the `ridequeues-backup` service principal
(certificate expires 2027-09-24). Exercises 3, 5 and 6 in §9 compare against
these real resources and are now available. See the
[validation record](../../docs/validation.md) for rollout results.

---

## 1. Terraform in terms you already know (dbt)

| dbt | Terraform | In this folder |
| --- | --- | --- |
| A model's SQL declares the table you want, not the steps to build it | A `resource` block declares the object you want | `resource "azurerm_storage_account" "backups" { … }` |
| `ref('model')` creates a dependency and orders the DAG | Referencing another resource's attribute creates a dependency | `azurerm_storage_account.backups.id` inside the container block |
| Adapter (dbt-duckdb, dbt-snowflake) talks to a platform | Provider (azurerm, azuread) talks to a platform's API | `versions.tf` |
| `sources` read things dbt does not build | `data` blocks read things Terraform does not manage | `data "azurerm_subscription" "current"` |
| `vars` | `variable` blocks | `variables.tf` |
| `dbt compile` / dry run shows what would run | `terraform plan` shows exactly what would change | You review this before anything happens |
| `dbt run` | `terraform apply` | Creates the resources |
| `packages.yml` + lock | `required_providers` + `.terraform.lock.hcl` | Pins azurerm 4.81.0, azuread 3.10.0, random 3.9.1 |

**One big difference: state.** dbt does not need to remember what it built,
because the warehouse *is* the record. Terraform keeps its own record,
`terraform.tfstate`, mapping each block to a real Azure resource ID. Without
it, Terraform would try to create everything again. So:

- State is created by the first `apply` and lives only in this folder.
- It is **gitignored and must be treated as a secret**: it contains the storage
  account's access keys (see §6).
- Keep a private copy (for example in a password manager or a private drive).
  If it is lost, the Azure resources keep working, but Terraform no longer knows
  it manages them until you re-`import` them.

## 2. What gets created

```mermaid
flowchart TB
    subgraph Subscription["Subscription: RideLens (pay-as-you-go)"]
        Budget["Budget: $5/month<br/>email at 50/80/100%"]
        subgraph RG["Resource group: rg-ridequeues"]
            SA["Storage account<br/>ridequeues + 6 random chars<br/>LRS · TLS 1.2 · no public access<br/>14-day soft delete"]
            C["Container: backups<br/>evidence/ · state/ · manifests/"]
            LP["Lifecycle policy<br/>evidence → Cool 30d → Cold 90d"]
            SA --> C
            SA --> LP
        end
    end
    subgraph Entra["Microsoft Entra ID (your tenant)"]
        App["Application: ridequeues-backup<br/>+ public certificate"]
        SP["Service principal"]
        App --> SP
    end
    You["You (az login)"] -- "Blob Data Contributor<br/>on the storage account" --> SA
    SP -- "Blob Data Contributor<br/>on the backups container only" --> C
    Job["Daily backup job<br/>(private key on this PC)"] -. "signs in as" .-> SP
```

The 11 resources in the plan:

| Resource (file) | What it is | Why it exists | Approx. cost |
| --- | --- | --- | --- |
| `random_string.suffix` (storage.tf) | Six random characters | Storage names are global web addresses; the suffix avoids clashing with other customers. Generated once, then kept in state | Free |
| `azurerm_resource_group.main` (main.tf) | A folder for Azure resources | Groups everything so it can be found, costed and deleted together | Free |
| `azurerm_storage_account.backups` (storage.tf) | The storage service itself | Holds the archives | Pay per GB: about $0.10–2/month |
| `azurerm_storage_container.backups` (storage.tf) | A private "bucket" inside the account | The one place backup archives go; also the boundary for the backup job's permission | Free |
| `azurerm_storage_management_policy.tiering` (storage.tf) | Automatic tier changes | Old evidence is rarely read, so it moves to Cool (30 days) and Cold (90 days), roughly halving storage cost | Free |
| `azurerm_role_assignment.operator` (storage.tf) | Your permission to read/write blob data | Subscription Owner can manage the account but **cannot read blob contents** without a data role. You need it for restores | Free |
| `azuread_application.backup` (identity.tf) | The backup identity's definition | A non-human identity for scheduled jobs | Free |
| `azuread_service_principal.backup` (identity.tf) | That identity's usable form in your tenant | Roles are granted to service principals, not applications | Free |
| `azuread_application_certificate.backup` (identity.tf) | The identity's public certificate | Lets the job sign in with a private key instead of a password or MFA | Free |
| `azurerm_role_assignment.backup` (identity.tf) | The job's permission | Read/write blobs in the `backups` container only | Free |
| `azurerm_consumption_budget_subscription.monthly` (budget.tf) | A spending alarm | Emails you at 50%, 80% and 100% of $5. It warns; it does **not** stop spending | Free |

## 3. File tour

| File | Contents | Read it for |
| --- | --- | --- |
| `versions.tf` | Terraform version, providers, provider settings | Where Azure credentials come from (nowhere in the code) |
| `variables.tf` | Inputs with defaults and validation | What you can change without editing resources |
| `main.tf` | `data` lookups, `locals`, the resource group | How the certificate files are read |
| `storage.tf` | Storage account, container, lifecycle policy, your role | Storage security and cost settings |
| `identity.tf` | Application, service principal, certificate, job role | How unattended sign-in works |
| `budget.tf` | The budget alarm | `dynamic` blocks and `lifecycle` rules |
| `outputs.tf` | Values printed after apply | What goes into `.env` |
| `.terraform.lock.hcl` | Exact provider versions and checksums | Committed, like `uv.lock` |
| `.terraform/` | Downloaded provider plugins | Ignored; recreated by `terraform init` |

Terraform loads **every** `.tf` file in the folder as one configuration. The
split into files is only for people; the order of blocks does not matter.

## 4. How Terraform decides the order

Terraform builds a dependency graph from references, just as dbt builds its
DAG from `ref()`. Nothing here says "create X first"; the references imply it:

```mermaid
flowchart LR
    R[random_string.suffix] --> SA[storage_account]
    RG[resource_group] --> SA
    SA --> C[storage_container]
    SA --> LP[management_policy]
    SA --> OP[role_assignment.operator]
    App[azuread_application] --> SP[service_principal]
    App --> Cert[application_certificate]
    SP --> RA[role_assignment.backup]
    C --> RA
    Sub[(data: subscription)] --> B[budget]
```

Things without a path between them (for example the budget and the storage
account) are created in parallel.

To see the real graph: `terraform -chdir=infra/azure graph` prints it in DOT
format. Paste the output into an online Graphviz viewer to draw it.

## 5. Walking through the language features used

- **`resource "TYPE" "NAME"`**: `TYPE` comes from a provider, `NAME` is your
  label. The address `azurerm_storage_account.backups` is how you refer to it.
- **References** like `azurerm_resource_group.main.location` read an attribute of
  another resource. Some are only known after creation (Terraform shows
  `(known after apply)` in the plan).
- **`data` blocks** (`main.tf`) look things up. `azurerm_client_config` returns
  your signed-in object ID; that is how your role assignment targets *you*
  without hard-coding an ID.
- **`locals`** (`main.tf`) are named expressions. `pathexpand("~/.ridequeues")`
  turns `~` into your home folder; `jsondecode(file(...))` reads the
  certificate's validity dates.
- **String interpolation**: `"${var.name_prefix}${random_string.suffix.result}"`.
- **`validation`** (`variables.tf`) rejects bad input at plan time.
- **Nested blocks** such as `blob_properties { delete_retention_policy { … } }`
  configure sub-settings.
- **`dynamic "notification"`** (`budget.tf`) generates one block per list item,
  like a Jinja `{% for %}` loop in dbt.
- **`lifecycle { ignore_changes = [...] }`** tells Terraform to stop reacting to
  one attribute. The budget's start date is computed from `timestamp()`, which
  changes every run; without this, every plan would show a pointless update.
- **`try(expression, fallback)`** (`main.tf`, `identity.tf`) returns the fallback
  instead of failing. `file()` errors when a file is missing, and Terraform
  evaluates `locals` for every command, even `console`. Without `try()`, nothing
  would work until the certificate existed.
- **`lifecycle { precondition { … } }`** (`identity.tf`) is an assertion checked
  during `plan`, like a dbt test that runs before the model. Here it turns a
  missing certificate into a clear instruction instead of sending an empty
  certificate to Azure.

## 6. Security model: who can do what, and where secrets live

| Identity | Can do | Cannot do | How it signs in |
| --- | --- | --- | --- |
| You | Manage all resources (subscription Owner); read/write backup blobs | — | `az login` with MFA |
| `ridequeues-backup` service principal | Read, write and delete blobs in `backups` | See other containers, change settings, touch anything else | Private key on this PC |

Where sensitive material lives:

| Item | Location | In git? | Notes |
| --- | --- | --- | --- |
| Backup private key | `%USERPROFILE%\.ridequeues\backup-sp.pem` | No | Never read by Terraform. Anyone holding it can write to the backup container until it expires or the certificate is removed |
| Public certificate + dates | `%USERPROFILE%\.ridequeues\backup-sp.crt/.json` | No | Safe to share; uploaded by Terraform |
| `terraform.tfstate` | This folder | No (gitignored) | **Contains the storage account access keys**, because azurerm records them. Treat as a secret |
| `terraform.tfvars` | This folder | No (gitignored) | Your alert email |
| Tenant, client ID, account URL | `.env` / `terraform output` | No | Identifiers, not secrets |

**Why are there access keys at all?** Every storage account has two master
keys by default. The application never uses them (it uses Entra ID), but they
exist. Setting `shared_access_key_enabled = false` would make them unusable.
That is a good follow-up exercise (see §9), left out of the first version
because it also needs `storage_use_azuread = true` in the provider block and
changes how Terraform itself talks to storage.

Why a **certificate** rather than a client secret: a secret is a password that
travels with every sign-in and must sit in a config file. With a certificate,
the job signs a short request with the private key; the key itself is never
sent. Azure's mandatory MFA applies to people, not to service principals, so
the job keeps working when your own session expires.

## 7. Running it

`terraform plan` needs `backup-sp.crt` and `backup-sp.json`, which
`uv run ridequeues backup-certificate` creates (plan Task 11; needs
`uv sync --extra azure`). Without them, a plan reads your account, then stops
with `Resource precondition failed … Run uv run ridequeues backup-certificate
first.` `console` and `validate` work without the certificate. The Python side
that uses this identity is explained in the
[backup walkthrough](../../docs/backup_walkthrough.md).

```powershell
# One-time: variables (gitignored). Save as UTF-8 without BOM (VS Code default).
#   infra/azure/terraform.tfvars:
#   alert_email = "you@example.com"

az account show --query name -o tsv                  # must print RideLens
terraform -chdir=infra/azure init                     # download providers
terraform -chdir=infra/azure plan -out=backup.tfplan  # preview, saved to a file
terraform -chdir=infra/azure apply backup.tfplan      # do exactly what was previewed
terraform -chdir=infra/azure output                   # values for .env
```

Saving the plan with `-out` and applying that file guarantees that what you
reviewed is what runs. Plan files are gitignored because they can contain
sensitive values.

**Reading a plan:**

| Symbol | Meaning | Worry? |
| --- | --- | --- |
| `+` create | New resource | Expected on first apply |
| `~` update in-place | Setting changes, resource kept | Usually fine; read what changes |
| `-/+` replace | Destroy then recreate | **Yes, for the storage account**: replacing it deletes every backup |
| `-` destroy | Resource removed | Only on purpose |

The first apply should say `11 to add, 0 to change, 0 to destroy`. It takes a
few minutes. New role assignments can take up to about ten minutes to take
effect afterwards.

## 8. Day-two operations

| Task | How |
| --- | --- |
| See what Terraform manages | `terraform -chdir=infra/azure state list` |
| Inspect one resource | `terraform -chdir=infra/azure state show azurerm_storage_account.backups` |
| Change the budget | Edit `monthly_budget` in `terraform.tfvars`, then plan and apply (`~` update) |
| Rotate the certificate (yearly) | `uv run ridequeues backup-certificate --force`, then plan and apply. The old certificate is replaced |
| Detect manual changes made in the portal ("drift") | `terraform plan` shows the difference and offers to undo it |
| Upgrade providers | `terraform init -upgrade`, then review the plan carefully |
| Tear down | `terraform destroy`. **This deletes all backups.** Soft delete keeps blobs recoverable for 14 days only while the account exists |

## 9. Exercises to build understanding

None of these change anything in Azure unless you apply.

1. **Evaluate expressions:** `terraform -chdir=infra/azure console`, then try
   `pathexpand("~/.ridequeues")`, `formatdate("YYYY-MM-01'T'00:00:00Z", timestamp())`,
   `can(regex("^[a-z0-9]{3,18}$", "RideQueues"))`, `local.certificate` (null
   until the certificate exists) and `var.monthly_budget`. Type `exit` to leave.
2. **Validation and preconditions:** run
   `terraform -chdir=infra/azure plan -var alert_email=you@example.com -var name_prefix=Ride-Queues`
   Before the certificate exists you get **two** errors at once: Terraform
   reports every problem it finds in a pass, not just the first. The variable
   `validation` (from `variables.tf`) checks inputs as soon as they are read;
   the `precondition` (from `identity.tf`) checks a resource's assumptions while
   that resource is planned. Each prints your own `error_message`. Neither
   changes anything.
3. **In-place update vs replace:** after the first apply, plan with
   `-var monthly_budget=10` (expect `~`), then with `-var location=eastus`
   (expect `-/+` on almost everything). Do **not** apply the second one. Why
   does changing the region force replacement?
4. **Dependency graph:** run `terraform graph` and find the path from
   `azuread_application.backup` to `azurerm_role_assignment.backup`.
5. **Hardening (a real change to try later):** disable shared keys. Add
   `shared_access_key_enabled = false` to the storage account and
   `storage_use_azuread = true` to the azurerm provider, plan, and read what
   changes. Then confirm backups still work, since the app never uses keys.
6. **Least privilege check:** after apply, open the storage account's
   *Access control (IAM)* page in the portal. Compare the role assignments
   shown for the account with those shown on the `backups` container.

## 10. Glossary

| Term | Meaning |
| --- | --- |
| Tenant | Your organization's identity directory in Microsoft Entra ID ("Default Directory") |
| Subscription | A billing container for resources (`RideLens`) |
| Resource group | A folder of resources within a subscription |
| Control plane / data plane | Managing a resource (create an account) vs using it (read a blob). They need different roles |
| RBAC role assignment | "This identity has this role at this scope" |
| Scope | Where a role applies: subscription, resource group, resource, or a container |
| Application / service principal | A non-human identity's definition / its usable instance in the tenant |
| LRS | Locally redundant storage: three copies in one datacenter |
| Hot / Cool / Cold | Access tiers: cheaper storage, more expensive reads, minimum storage days |
| Soft delete | Deleted items stay recoverable for a set number of days |
| State | Terraform's record of which real resources its blocks correspond to |
| Provider | Plugin that turns Terraform blocks into API calls |

## Further reading

- [Terraform tutorials: Get started with Azure](https://developer.hashicorp.com/terraform/tutorials/azure-get-started)
- [azurerm provider documentation](https://registry.terraform.io/providers/hashicorp/azurerm/latest/docs)
- [azuread provider documentation](https://registry.terraform.io/providers/hashicorp/azuread/latest/docs)
- [Azure Blob Storage access tiers](https://learn.microsoft.com/en-us/azure/storage/blobs/access-tiers-overview)
- [Azure RBAC overview](https://learn.microsoft.com/en-us/azure/role-based-access-control/overview)
- [Application and service principal objects](https://learn.microsoft.com/en-us/entra/identity-platform/app-objects-and-service-principals)

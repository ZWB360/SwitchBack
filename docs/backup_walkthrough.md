# Incremental backups: a Python walkthrough

This explains the Python side of learning module 1: how RideQueues now backs up
only what is new, keeps a copy in Azure Blob Storage, and restores from it. The
Azure resources themselves are covered in the
[Terraform walkthrough](../infra/azure/README.md).

Where the files come from is explained in the
[ingestion walkthrough](ingestion_walkthrough.md).

Read it top to bottom once, then do the exercises in §10. They run in a scratch
folder and never touch `data/live`, `data/backups` or Azure.

**Status (2026-09-24):** built and tested on branch `feat/incremental-backup`
(270 tests pass locally; the 6 `azure`-marked tests pass with Azurite
running). Not merged, not rolled out: the running service still writes full
archives.

---

## 1. The idea in dbt terms

| dbt | Backups | Where |
| --- | --- | --- |
| Incremental model: `where not exists` against the target table | Archive only evidence files the ledger has not seen | `_select_evidence` in `incremental_backup.py` |
| The target table remembers what was loaded | The **ledger** (`data/backups/ledger.sqlite`) remembers every archived file | `backup_ledger.py` |
| `unique_key`; a changed row is merged again | A changed **enrichment** file is archived again; restore takes the newest copy | same |
| A source that must never change (an append-only log) failing a test | A changed **raw** file stops the run and names the file | same |
| Small dimension rebuilt with a full refresh each run | `state/` is snapshotted whole every run | `snapshot_state` in `backup.py` |
| `dbt build` writes, then tests before publishing | Each ZIP is written to `.partial`, verified, then renamed into place | `write_archive` in `backup.py` |
| Adapter (duckdb, snowflake) behind one interface | `BlobStore` protocol: Azure in production, a folder in tests | `blobstore.py` |

Why two kinds of archive? Raw evidence never changes and cannot be recreated,
so it is archived once and kept forever. State (`enrichment.sqlite` is ~505 MB
and changes hourly) must be captured whole each day but only recent copies are
useful, so snapshots are kept by count.

## 2. What one run does

`run_backup(settings)` is what the `backup-watch` worker, the Dagster
`verified_backup` asset and `ridequeues backup` all call.

```mermaid
flowchart TD
    L["Take .backup.lock<br/>open ledger (refuse another dataset)"] --> R1
    R1["Retry pending uploads, oldest first"] --> S
    S["1. Snapshot state/ (SQLite online backup)"] --> E
    E["2. List raw/ + enrichment/<br/>compare with ledger"] --> Q{"New or changed<br/>files?"}
    Q -- yes --> EA["Write evidence/TOKEN.zip<br/>verify, record in ledger as pending"]
    Q -- no --> SA
    EA --> SA["Write state/TOKEN.zip<br/>verify, record as pending"]
    SA --> U["Upload pending archives<br/>confirm size + MD5, write manifest,<br/>mark uploaded"]
    U --> P["Prune: keep newest 7 local per kind,<br/>newest 30 remote state snapshots"]
```

The order of steps 1 and 2 matters and is inherited from the old backup:
collectors write raw files **before** they advance their cursors in `state/`.
Snapshotting state first means a restored cursor can never point past evidence
that is missing from the backup. Both functions carry a comment saying so.

## 3. File tour

| File | What it does |
| --- | --- |
| `backup.py` | Shared building blocks: `snapshot_state`, `evidence_files`, `write_archive`, `verify_backup` (formats 1 and 2), `restore_members`. `create_backup` still makes one full format-1 archive (`ridequeues backup --full`) |
| `backup_ledger.py` | The SQLite ledger: `archives` and `files` tables plus a `metadata` table naming the dataset it belongs to |
| `incremental_backup.py` | `run_backup`, `import_base`, `rebuild_ledger`, `restore_remote`, and the upload and pruning rules |
| `blobstore.py` | `BlobStore` protocol, `LocalDirBlobStore` (a folder that acts like Azure), `AzureBlobStore`, credential selection |
| `backup_identity.py` | Makes the service principal's certificate (`ridequeues backup-certificate`) |
| `operations.py`, `orchestration/definitions.py`, `cli.py` | Entry points, now calling `run_backup` |
| `dashboard/panels/operations.py` | Data health shows "N archive(s) awaiting upload" and the reason |

## 4. The ledger

```text
archives(kind, token, created_at, local_path, size, md5, status, parent, uploaded_at)
files(path, sha256, size, mtime_ns, token)
metadata(key, value)            -- data_root and is_demo this ledger belongs to
```

- **One row per archived file**, holding its SHA-256 and the archive (`token`)
  that holds its newest copy.
- **Fast path:** hashing ~100k files daily would be slow, so a file whose size
  and modification time (`mtime_ns`) match the ledger is skipped unhashed. If
  only the time changed, the file is hashed; same hash means "touched, not
  changed" and the new time is recorded ("re-stamped").
- **Imported base files have no `mtime_ns`**, so the first run after rollout
  hashes every file once. Expect it to take several minutes.
- **Dataset binding:** the ledger stores the dataset path and demo flag and
  refuses to be used by another dataset. One `RQ_BACKUP_DIR` per dataset.
- **Transactions:** an archive and its files are recorded in one transaction,
  after the ZIP has verified. A crash mid-run leaves only a `.partial` file.

## 5. Archives and what lands in Azure

Both archive formats are ordinary ZIPs with a `backup-manifest.json` listing
every member with its SHA-256 and size. `verify_backup` re-reads every member
and checks it against that list, and also rejects unsafe paths such as `../` or
`.env`.

| Format | Made by | Contains |
| --- | --- | --- |
| 1 | `create_backup` / `ridequeues backup --full` | Everything: state and all evidence |
| 2 | `run_backup` | `kind: evidence` (new files only) or `kind: state`, plus `token` and `parent` |

Each evidence archive's `parent` is the previous evidence token, so the archives
form a chain. The container layout:

```text
backups/
  evidence/<token>.zip           kept forever; Cool after 30 days, Cold after 90
  state/<token>.zip              newest 30 kept (pruned by count, in code)
  manifests/evidence/<token>.json
  manifests/state/<token>.json   the manifest again, readable without downloading a ZIP
```

The small manifest blobs let `rebuild_ledger` and `restore_remote` read the whole
chain by downloading kilobytes, not gigabytes.

Tokens look like `20260924T170914_dc889e01`: a UTC timestamp to sort by, plus 8
random hex characters so two runs in the same second cannot collide.

## 6. Talking to Azure from Python

### The `BlobStore` interface

`BlobStore` is a
[`typing.Protocol`](https://docs.python.org/3/library/typing.html#typing.Protocol):
any class with the right methods (`upload_file`, `properties`, `list_names`,
`download_file`, `read_bytes`, `delete`, …) fits, without inheriting from it.
Production uses `AzureBlobStore`; unit tests use `LocalDirBlobStore`, a folder
that copies Azure's one important rule: **uploading to an existing name fails**
(`BlobExistsError`). That keeps tests offline (NFR-4) and fast.

### azure-storage-blob

The SDK's `ContainerClient` points at one container. The calls used:

| Our method | SDK call | Note |
| --- | --- | --- |
| `upload_file` | `upload_blob(name, stream, overwrite=False, content_settings=ContentSettings(content_md5=…), max_concurrency=4)` | `overwrite=False` makes Azure refuse an existing name. Large files are sent as parallel blocks |
| `properties` | `get_blob_client(name).get_blob_properties()` | Size and the stored MD5 |
| `list_names` | `list_blobs(name_starts_with=prefix)` | Prefixes act like folders |
| `download_file` | `download_blob(name, max_concurrency=4).readinto(file)` | Streams to disk |

**What the MD5 check does and does not prove.** We compute the archive's MD5
locally and store it on the blob. After upload, `_upload_one` re-reads the
blob's size and stored MD5 and compares them with the ledger. That proves the
blob exists, has the right length, and is *our* upload, not a different file
under the same name. It does not make Azure re-hash the bytes: for block uploads
Azure stores the MD5 we send. Bytes in transit are protected by HTTPS, and the
full byte-level check is the SHA-256 verification of every member when a
restore downloads an archive.

**Idempotence.** If the process dies after an upload but before the ledger says
"uploaded", the next run's upload gets `BlobExistsError`. The code then
compares size and MD5: a match counts as success, a mismatch raises
`RemoteMismatchError` and stops the run, because something unexpected is in the
container.

### azure-identity: who is uploading

The storage account allows only Entra ID sign-in (no keys, no SAS tokens).
`_credential` picks one of two credential classes:

| Settings | Credential | Used by |
| --- | --- | --- |
| All three `RQ_BACKUP_AZURE_TENANT_ID`, `…_CLIENT_ID`, `…_CLIENT_CERTIFICATE_PATH` set | `CertificateCredential` | The unattended worker and Dagster, as `ridequeues-backup` |
| None set | `DefaultAzureCredential` | You, interactively, after `az login` |
| Some set | Error: "set all … or none" | Guards a half-edited `.env` |

How a certificate sign-in works: the SDK builds a short signed statement ("I am
client X") using the private key in `backup-sp.pem`, sends it to Entra ID, and
receives an access token for Azure Storage, valid for about an hour. That token
goes on each storage request. The private key itself is never sent, and Entra
ID checks the signature against the public certificate Terraform uploaded.

`DefaultAzureCredential` tries several sources in turn (environment variables,
managed identity, and your Azure CLI session, among others) and uses the first
that works. Interactive browser pop-ups are switched off so a background job
can never hang waiting for one.

**Errors you can act on.** A rejected sign-in (`ClientAuthenticationError`) or
a 403 is re-raised as `BackupAuthError`. Its message names the identity and
lists what to check: the three settings, certificate expiry, `az login`, and
the Storage Blob Data Contributor role.

### Local-only mode

With `RQ_BACKUP_AZURE_ACCOUNT_URL` empty, `blob_store_from_settings` returns
`None`: archives stay local, nothing imports the Azure SDK, and CI and the demo
need no cloud (NFR-3). Demo datasets never upload, whatever the settings.

## 7. Failures and retention

Every archive in the ledger is either `pending` or `uploaded`:

```mermaid
stateDiagram-v2
    [*] --> pending: archive written and verified
    pending --> pending: upload fails (retried first next run)
    pending --> uploaded: size + MD5 confirmed, manifest written
    uploaded --> local_copy_removed: more than RQ_BACKUP_LOCAL_KEEP newer
    uploaded --> deleted: state only, more than RQ_BACKUP_REMOTE_STATE_KEEP newer
```

- **Failed upload:** the archive stays local and `pending`; its files still
  count as archived, so tomorrow's archive does not repeat them. The next run
  uploads pending archives first, oldest first. Data health shows the count.
- **Pruning never deletes evidence that is not confirmed remote.** Without a
  remote, evidence archives are never deleted locally, since they are the only
  copy. Local state snapshots are always bounded.
- **Remote evidence is never deleted by code.** Only state snapshots are pruned
  remotely.

What this means after rollout: the imported Sept 23 full archive is the oldest
evidence archive. About a week later, when 7 newer evidence archives exist, it
is deleted **locally**, leaving the Azure copy. That is the design (bounded disk,
NFR-5), not a surprise.

## 8. Restore and recovery

| Situation | Command | What happens |
| --- | --- | --- |
| Lost the PC or `data/backups/` | `ridequeues restore-remote <empty dir>` | Downloads every evidence archive plus the newest state snapshot, verifies each, and extracts. Later archives win for re-archived enrichment files |
| New PC, continue backing up | `ridequeues rebuild-backup-ledger` | Rebuilds the ledger from the remote manifests so existing evidence is not uploaded again |
| First rollout | `ridequeues import-backup-base <full zip>` | Uploads an existing format-1 archive as the chain's first evidence archive and seeds an **empty** ledger with its files |
| Old style, any time | `ridequeues backup --full --output <dir>`, `restore <zip> <dir>` | Unchanged |

`restore-remote` and `rebuild-backup-ledger` need `RQ_BACKUP_AZURE_ACCOUNT_URL`.
Restore always requires an empty target and leaves `.restore-incomplete` if
interrupted, as before.

## 9. How it is tested

| Layer | Tool | Runs |
| --- | --- | --- |
| Settings, ledger, archive rules, uploads, retention, restore | pytest with `LocalDirBlobStore` and a `FailingStore` subclass that simulates outages | Always (`uv run pytest`) |
| The real SDK against a real storage API | [Azurite](https://learn.microsoft.com/en-us/azure/storage/common/storage-use-azurite), Microsoft's local emulator, via tests marked `azure` | Locally when Azurite runs; in CI as a service container |
| Certificate generation and credential selection | `azure`-marked tests (no network) | With `uv sync --extra azure` |

Two bugs were found by tests while building this, both absent from the plan:

1. `write_archive` wrote its `.partial` file before creating the `evidence/`
   folder, so the very first incremental archive failed.
2. Without a remote, pruned local state snapshots stayed `pending` in the
   ledger. Enabling Azure later would then fail every run with "archive is
   missing locally". Now they are removed from the ledger when deleted, and a
   test turns a remote on after local-only runs.

## 10. Exercises

These use a scratch dataset in a temp folder. Running from outside the
repository means no `.env` is read, so `data/live`, `data/backups` and Azure
are out of reach. Until the branch is merged, point `$repo` at the worktree.

```powershell
$repo = "D:\Repos\RideQueues\.worktrees\incremental-backup"   # D:\Repos\RideQueues after merge
$lab = "$env:TEMP\rq-backup-lab"
New-Item -ItemType Directory $lab -Force | Out-Null
Set-Location $lab
uv run --project $repo ridequeues --data-dir live init
New-Item -ItemType Directory live\raw\wait_times\date=2026-09-24 -Force | Out-Null
Set-Content live\raw\wait_times\date=2026-09-24\poll-1.json '{"rides": 1}'
```

1. **Incremental runs.** Run `uv run --project $repo ridequeues --data-dir live backup`
   twice. The first reports `"new_evidence_files": 4` (your file plus three
   empty `_schema.parquet` files from `init`). The second reports
   `"evidence_archive": null` and still writes a state archive. Add a second
   poll file and run again: what does the new evidence archive contain? Check
   with `uv run --project $repo ridequeues verify-backup <path from the output>`.
2. **Read the ledger.** Why is every archive `pending`?
   ```powershell
   uv run --project $repo python -c "import sqlite3; db = sqlite3.connect('data/backups/ledger.sqlite'); [print(r) for r in db.execute('select kind, token, status, size from archives')]; [print(r) for r in db.execute('select path, token from files')]"
   ```
3. **Break the immutability rule.** Change `poll-1.json` to `{"rides": 2}` and
   run a backup. It exits with `Previously backed-up immutable raw file changed:
   raw/wait_times/date=2026-09-24/poll-1.json`. Put `{"rides": 1}` back and run
   again: it passes. The file's time changed, so it was hashed, matched, and
   re-stamped.
4. **A folder as Azure.** Upload everything to a local "remote", then restore
   from it:
   ```powershell
   uv run --project $repo python -c "from pathlib import Path; from ridequeues.config import Settings; from ridequeues.blobstore import LocalDirBlobStore; from ridequeues.incremental_backup import run_backup, restore_remote; s = Settings(data_dir=Path('live')); store = LocalDirBlobStore(Path('fake-azure')); r = run_backup(s, store); print(r['uploaded']); print(restore_remote(s, Path('restored'), store))"
   ```
   Open `fake-azure\` and compare it with the layout in §5. Why were the older
   `pending` archives uploaded too? Which state snapshot did `restored\` get?
5. **Watch the tests catch a mistake.** From `$repo`, edit `_prune` in
   `src/ridequeues/incremental_backup.py`: change
   `(kind == "evidence" or store is not None)` to `store is not None`. Run
   `uv run pytest tests/test_incremental_backup.py -q`. Two tests fail. Read
   `test_without_remote_evidence_is_never_pruned_but_state_is`: what would this
   one-line change have done to a PC with no Azure configured? Undo with
   `git checkout -- src`.
6. **Real SDK, local emulator.** In a second terminal run
   `azurite --silent --location $env:TEMP\azurite`, then, from `$repo`,
   `uv run pytest -m azure -v`. All six pass. Stop Azurite and run again: three
   skip, because only three tests need a storage API. Read
   `test_rejected_identity_is_reported_as_auth_error`: how does it produce a
   sign-in failure without a real Azure account?

Clean up afterwards with `Remove-Item -Recurse -Force $lab`.

## 11. Before rollout: one ordering rule

Once this branch is merged, the next service start (including a Windows reboot)
runs `run_backup` in the `backup-watch` worker. If that happens **before**
`import-backup-base`, the first run treats every file as new: it writes a
multi-GB evidence archive, and `import-backup-base` then refuses because the
ledger is no longer empty. Keep the branch unmerged until the rollout session,
and there follow the plan's Task 17 order: certificate, Terraform, `.env`,
import the base, first manual run, then restart the service.

## 12. Glossary

| Term | Meaning |
| --- | --- |
| Evidence | Raw poll files and enrichment files: immutable source data |
| State | `state/` SQLite and JSON plus curation files: small, mutable, snapshotted |
| Ledger | Local SQLite record of every archived file and archive |
| Token | An archive's name: UTC timestamp plus random suffix |
| Chain | The evidence archives in order, each naming its `parent` |
| Base | The imported full archive that starts the chain |
| Pending / uploaded | Archive not yet / confirmed present in Azure |
| Protocol | A Python type defined by the methods it has, not by inheritance |
| Credential | An object that obtains access tokens for the Azure SDK |
| Azurite | Microsoft's local Azure Storage emulator |

## Further reading

- [Azure Blob Storage client library for Python](https://learn.microsoft.com/en-us/python/api/overview/azure/storage-blob-readme)
- [Azure Identity client library for Python](https://learn.microsoft.com/en-us/python/api/overview/azure/identity-readme)
- [Authenticate with a certificate (service principal)](https://learn.microsoft.com/en-us/entra/identity-platform/certificate-credentials)
- [Use Azurite for local Azure Storage development](https://learn.microsoft.com/en-us/azure/storage/common/storage-use-azurite)
- [SQLite online backup API](https://www.sqlite.org/backup.html), used by `snapshot_state`

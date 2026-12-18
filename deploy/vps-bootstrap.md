# Cheap VPS Deployment Guide (SwitchBack Mobile + Collector)

Move SwitchBack off your desktop PC onto a single ~$7–$15/month Linux VPS (for example, Hetzner Cloud `CAX21`: 4 Arm vCPU, 8 GB RAM, 80 GB NVMe) with zero open inbound firewall ports.

## 1. Host sizing & filesystem
- **Minimum recommended:** 4 vCPU, **8 GB RAM**, 80 GB SSD.
- **Headless mode (default in `compose.vps.yml`):** `RQ_DASHBOARD_ENABLED=false` skips Streamlit (~200 MB RAM saved) and serves the fast Mobile PWA + FastAPI on port `8502` alongside the collector, dbt model worker, enrichment, and Azure backups. Set `RQ_DASHBOARD_ENABLED=true` anytime if you also want Streamlit.
- **Rolling hot window:** `RQ_WAREHOUSE_HOT_DAYS=45` keeps DuckDB compact (< 1 GB for 14 parks) and dbt builds fast while retaining 100% of immutable raw files for off-site Azure backups.
- **Filesystem note:** Format any dedicated `/data` volume as **XFS** (not ext4) if collecting many parks. With a 14-park `parks.local.yml` (~16k files/day), an 80 GB root volume easily holds a year+ of raw history.

## 2. Install Docker & clone
```bash
curl -fsSL https://get.docker.com | sh
git clone https://github.com/ZWB360/SwitchBack.git /opt/switchback
cd /opt/switchback
```

## 3. Configure focused parks & `.env`
1. Copy your favorite parks list to `/opt/switchback/parks.local.yml` (10–25 parks keeps 5-minute polls under 30 seconds).
2. Create `/opt/switchback/.env` from `.env.example` and set:
   ```dotenv
   RQ_IMAGE=ghcr.io/zwb360/switchback:latest
   RQ_CONTACT_EMAIL=your-real-email@domain.com
   RQ_API_KEY=<generate-a-long-shared-passphrase-for-friends>
   RQ_DASHBOARD_ENABLED=false
   RQ_DUCKDB_MEMORY_LIMIT=2GB
   RQ_WAREHOUSE_HOT_DAYS=45
   RQ_WAREHOUSE_RETAIN_VERSIONS=2
   RQ_ENABLE_BACKUPS=true
   RQ_BACKUP_AZURE_ACCOUNT_URL=https://<your-account>.blob.core.windows.net
   RQ_BACKUP_AZURE_TENANT_ID=<tenant-id>
   RQ_BACKUP_AZURE_CLIENT_ID=<client-id>
   RQ_BACKUP_AZURE_CLIENT_CERTIFICATE_PATH=/certs/backup-sp.pem
   RQ_BACKUP_CERT_HOST_DIR=/root/.ridequeues
   CLOUDFLARE_TUNNEL_TOKEN=<token-from-cloudflare-zero-trust>
   ```
3. Copy your Azure backup service principal PEM to `/root/.ridequeues/backup-sp.pem` (`chmod 600`).

## 4. Start the stack (with Cloudflare Tunnel)
In Cloudflare Zero Trust → Networks → Tunnels, create a Named Tunnel pointing `switchback.yourdomain.com` → `http://dashboard:8502`. Optionally enable Cloudflare Access (free up to 50 users) to restrict login to your and your friends' email addresses.

```bash
# Pull prebuilt multi-arch (amd64/arm64) image from GHCR and start
docker compose -f docker-compose.yml -f deploy/compose.vps.yml pull
docker compose -f docker-compose.yml -f deploy/compose.vps.yml --profile tunnel up -d
```

*(If building directly on the VPS instead of pulling from GHCR, pass `--build` instead of `pull`.)*

## 5. Verify
```bash
docker compose -f docker-compose.yml -f deploy/compose.vps.yml logs -f dashboard
curl -s http://127.0.0.1:8502/health
curl -s http://127.0.0.1:8502/app/config
```

Open `https://switchback.yourdomain.com` on your phone and tap **Add to Home Screen**.

# Stremnab

> [!IMPORTANT]
> **Disclaimer & Non-Affiliation**: Stremnab is an open protocol adapter that translates Stremio addon manifest/stream JSON responses into Torznab RSS/XML feeds. It does **not** host, index, cache, or distribute any media files or copyrighted content, and it does **not** include any built-in media sources, indexers, or API credentials. Users must supply their own third-party addon manifest URLs and download clients, and are solely responsible for ensuring their configuration and usage comply with applicable laws and terms of service. This project is not affiliated with, endorsed by, or connected to Stremio or any third-party addons or clients.
>
> **Contact**: For questions or legal/takedown inquiries, contact `ivy22.cmyk@gmail.com`.

**Stremnab** is a lightweight Rust bridge that exposes Stremio addon manifests as a **Torznab** indexer for **HolyArrs**, **Prowlarr**, **Sonarr**, and **Radarr**.

## Features

- **Zero-Toll Web UI**: Served from memory as a single static HTML page with no external CDNs, fonts, or background polling.
- **Manifest Management**: Add `https://` or `stremio://` addon manifest URLs, toggle individual manifests **Enabled / Paused** without deleting them, and persist config atomically to disk.
- **Live Stream Tester**: Select one, multiple, or all active manifests and test them against an **IMDb ID** (`tt1254207`) or a **Movie / TV Show name** (resolved via Cinemeta).
- **Torznab Compatible**: Supports `t=caps`, `t=movie`, `t=tvsearch`, and empty `t=search` connectivity checks with Categories `2000` (Movies) and `5000` (TV), extracting `infohash`, `size`, `seeders`, `imdbid`, and tracker URLs.
- **15-Minute Bounded Cache**: Caches full addon responses per `media_type:stream_id` (up to 256 entries, 900s TTL), skips caching failed upstream timeouts, and invalidates automatically when manifests change.
- **Security Hardened**: SSRF & redirect validation, bounded upstream response sizes, IMDb/season/episode sanitization, strict CSP/security headers, and optional constant-time `API_KEY` authentication.
- **Multi-Arch Docker Images**: Published to GHCR for `linux/amd64`, `linux/arm64` (Raspberry Pi 64-bit), and `linux/arm/v7` (Raspberry Pi 32-bit).

---

## Quick Start

### Docker Run (GHCR Prebuilt Image)

```bash
docker run -d \
  --name stremnab \
  --restart unless-stopped \
  --security-opt no-new-privileges:true \
  -p 8787:8787 \
  -e PORT=8787 \
  -e DATA_PATH=/data/config.json \
  -e ALLOW_PRIVATE_NETWORKS=false \
  -v "$(pwd)/data:/data" \
  ghcr.io/ivy22-cmyk/stremnab-torznab-bridge:latest
```

### Docker Compose

Use the included [docker-compose.yml](docker-compose.yml):

```bash
# Pull prebuilt image from GHCR (recommended for Raspberry Pi)
docker compose up -d

# Or build locally
docker compose up -d --build
```

Verify the health endpoint:

```bash
curl -f http://localhost:8787/health
# ok
```

---

## Configuration (Environment Variables)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `AUTH_USER` *(or `ADMIN_USER`)* | *(unset)* | Optional username required alongside `AUTH_PASSWORD` to sign into the Web UI (`/ui/*`). |
| `AUTH_PASSWORD` *(or `ADMIN_PASSWORD`)* | *(unset)* | Password required to sign into the Web UI and manage manifests/API keys (`/ui/*`). Leave unset (or set `UI_AUTH=false`) for **Open Local Mode**. |
| `UI_AUTH` | `true` *(when password is set)* | Set to `false` to hide the Web UI login gate when running locally, even if `AUTH_PASSWORD` is set. |
| `API_KEY` *(or `TORZNAB_API_KEY`)* | *(unset)* | Optional static Torznab API key configured via Docker for external `/api` clients (you can also create, toggle, and revoke keys in the Web UI). |
| `REQUIRE_API_KEY` | `false` | Force `/api` to require an API key even before any keys are created (automatically enforced once any API key or `API_KEY` exists). |
| `PORT` | `8787` | HTTP listening port. |
| `DATA_PATH` | `/data/config.json` | Path where configured manifests are persisted. |
| `ALLOW_PRIVATE_NETWORKS` | `false` | Set to `true` only if connecting to Stremio addons hosted on `localhost`, LAN IPs, or the same Docker network. |
| `TORRENTS_ONLY` | `true` | Filters out direct HTTP `.mkv`/`.mp4` streams from `/api` so Torznab clients only receive `infoHash`, `magnet:`, and `.torrent` results. Set `false` to include direct HTTP URLs. |
| `ADDON_TAG_POSITION` | `end` | Appends `[AddonName]` at the end of `<title>` (`end`) so *arr title parsing succeeds while keeping the source readable. Set to `none` to emit addon name only in XML metadata (`description`, `source`, `jackettindexer`, `torznab:attr name="indexer"`). |
| `REQUEST_TIMEOUT_SECS` | `25` | Upstream addon HTTP timeout in seconds (clamped between `3` and `90`). |

---

## Connecting HolyArrs / *arr Apps

1. Open `http://<server-ip>:8787` in your browser, sign in if `AUTH_USER`/`AUTH_PASSWORD` is configured, and click **+ Add** to add your Stremio addon `manifest.json` URLs.
2. Open **API Keys** (key icon in the header) to create an API key (e.g. `HolyArrs`), copy the key or full `/api?apikey=...` URL, or enable/disable keys.
3. Open **Settings** (gear icon in the header) to view your Torznab endpoint URL and server configuration.
4. Optionally test manifests directly in the **Test Streams** accordion by IMDb ID or title.
5. In **HolyArrs → Settings → Sources** (or Prowlarr/Sonarr/Radarr Torznab indexer settings):
   - **URL**: `http://<server-ip>:8787/api` (or `http://stremnab:8787/api` on the same Docker network)
   - **API Key**: paste an active key from **API Keys** (or `API_KEY` from Docker env)
   - **Categories**: `2000` (Movies), `5000` (TV)
6. Click **Test** and save.

---

## Endpoints

| Endpoint | Auth | Description |
| :--- | :--- | :--- |
| `GET /` | Public | Web UI (also handles `/?t=...` Torznab queries) |
| `GET /health` | Public | Health check (`ok`) |
| `GET /api` | API Key *(when configured)* | Torznab XML API (`t=caps`, `movie`, `tvsearch`, `search`) via `?apikey=`, `X-Api-Key`, or `Bearer` |
| `GET /ui/status` | Public | Reports `{ username_required, password_configured, ui_auth_required, api_key_required, torrents_only, addon_tag_in_title }` |
| `GET/POST/PATCH/DELETE /ui/manifests` | `X-Admin-User` / `X-Admin-Password` *(if `UI_AUTH` active)* | List, add, enable/disable, or remove manifests |
| `GET/POST/PATCH/DELETE /ui/keys` | `X-Admin-User` / `X-Admin-Password` *(if `UI_AUTH` active)* | List, create, enable/disable, or revoke `/api` keys |
| `POST /ui/test` | `X-Admin-User` / `X-Admin-Password` *(if `UI_AUTH` active)* | Test selected manifests by IMDb ID or Movie/TV title |

---

## Local Development

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo run --release
```

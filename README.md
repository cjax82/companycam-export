# companycam-export

Exports an entire CompanyCam account to a folder: every project (active, archived and deleted) with original and annotated photos, photo captions, tags and comments, project comments, labels, assigned users, documents, checklists and the project notepad. Every folder gets human-readable notes.

It runs as a Docker stack on the SoFlo server, controlled from **Dockhand** and a built-in **web status page**. It writes straight to a USB drive when one is connected, and holds files on the server only when the drive isn't there.

## How it runs

The stack uses `restart: unless-stopped`, like every SoFlo container. It works in cycles:

1. **Start:** reconnects the USB drive, moves any files waiting on the server onto it, then exports. The first run exports everything. Later runs only fetch new or changed work, so they're quick.
2. **Idle:** the status page stays up and shows the result.
3. **After `CHECK_EVERY_MINUTES` (default 30):** it exits, Docker restarts it, and the next cycle begins.

Restarting each cycle is how a newly plugged-in USB drive gets noticed. Docker only attaches the drive when the container starts. It also means new CompanyCam work keeps flowing into the export until you cancel CompanyCam.

- **To pause:** press **Pause** on the status page. It finishes the current project and stays paused across restarts until you press **Resume**.
- **To turn it off completely:** press **Stop** on the stack in Dockhand.

## Output layout

```
CompanyCam-Export/
├── _EXPORT_SUMMARY.md          counts, problems, how it's organized
├── _ALL_PROJECTS.csv           every project, address, contact, counts, folder path
├── _Jobber/
│   └── jobber_clients_import.csv   draft client list for Jobber's Import Clients
├── _Company/                   users, tags, groups
├── Active Projects/
│   ├── _README.md              table of every project in this folder
│   └── 123 Oak St [12345678]/     street address + CompanyCam ID (project name if no address)
│       ├── _PROJECT_NOTES.md   project name, address, map link, contact, labels, users,
│       │                       notepad, comments, checklist status, photo timeline
│       ├── Photos/
│       │   ├── _PHOTO_NOTES.md     each photo with time, who took it, caption, tags, comments
│       │   ├── _PHOTO_INDEX.csv    same, as a spreadsheet (with GPS)
│       │   └── 2026-03-14/
│       │       ├── 2026-03-14_093012_987654.jpg
│       │       └── 2026-03-14_093012_987654_annotated.jpg
│       ├── Documents/          + _README.md
│       ├── Checklists/         one .md per checklist ([x]/[ ] items)
│       └── _data/              raw JSON from CompanyCam
├── Archived Projects/
└── Deleted Projects/
```

Progress files (`_state/`: resume data, settings, `export.log`) always stay on the server.

## Setup

### 1. CompanyCam token
An Admin or Manager creates a token in the CompanyCam web app under **Integrations → Access Tokens**. Read-only access is enough. Never commit it to GitHub.

### 2. Build and push the image (Windows PC, PowerShell)
```powershell
cd "$HOME\Documents\GitHub\companycam-export"
docker build --platform linux/amd64 -t 82jax/companycam-export:latest -t 82jax/companycam-export:1.6.1 .
docker push 82jax/companycam-export:latest
docker push 82jax/companycam-export:1.6.1
```
The stack pins an exact version (`image: 82jax/companycam-export:1.6.1`), so pushing a new build never changes the server by itself. For a new release, change `VERSION` at the top of `export.py`, build and push with the new number, then update the `image:` line in Dockhand and redeploy.

### 3. Server folder
In File Station, create `docker/companycam-export/export`. Docker on the server won't create it for you, and the stack won't start without it.

### 4. Dockhand stack
1. Go to **Stacks → Create** and name it `companycam-export`.
2. **Compose file** (left): paste `docker-compose.yml`. **Validate** should show 0 errors.
3. **Env file** (right): paste `companycam-export.env`, then set `COMPANYCAM_TOKEN` (ideally as a secret), `USB_PATH` (if the drive is connected) and `UI_PASSWORD`.
4. **Create & Start**, then open `http://<server-ip>:8484`.

The first run is a test of the first 5 projects. Check those folders, then set the **Project limit** to `0` on the status page to export everything. No redeploy needed.

The stack has a healthcheck: Dockhand shows the container as unhealthy if the status page stops answering.

## Status page

Open **http://\<server-ip\>:8484** in any browser on your network (PC, phone or tablet).

- **Status:** exporting, pushing to the drive, up to date (with the time of the next check), paused, or out of disk space. Also shows the current project, a progress bar and the estimated time left.
- **This run:** counts of photos, annotated copies, documents, problems and API calls, plus elapsed time.
- **Storage:** whether the USB drive is connected, free space on the drive and the server, files waiting on the server, and where files are being written. You also set the **USB drive reserve (%)** here.
- **What to export:** the **Project limit** (starts at 5 for a test run; `0` = all projects) and **Re-check all projects**. Both are saved and survive restarts. A new limit applies even to a run in progress.
- **Log:** the live log.

After a test run the Status card says **Test run done** instead of showing a project name. That's expected: the current project only shows while one is exporting.

| Button | What it does |
|---|---|
| Push to drive now | Moves files waiting on the server to the connected drive. |
| Check drive now | Re-checks the drive's status and free space. |
| Pause / Resume | Pause finishes the current project, then holds, even across restarts. Resume starts a fresh run. |
| Check again now | Skips the rest of the wait and starts the next cycle right away. Use it after plugging in the drive. |
| Project limit → Save | Sets how many projects to export (`0` = all). Starts a run right away if it's idle. |
| Re-check all projects | Re-scans every project once, including finished ones, then turns itself off. Press again to cancel. |

Set `UI_PASSWORD` to require a password (user name `soflo`). Keep the page on your local network and don't publish it through the reverse proxy.

## USB drive (main destination)

Set `USB_PATH` to the drive's path. In File Station it shows as **usbshare1**, usually at `/volumeUSB1/usbshare`.

| Situation | What happens |
|---|---|
| Drive connected | Photos, documents and notes go directly to `CompanyCam-Export` on the drive. |
| Drive not connected | The stack still starts. The exporter sees that the drive is missing and saves to the server folder. |
| Drive plugged in later | Picked up at the next check (within `CHECK_EVERY_MINUTES`), or right away with **Check again now**. Waiting files are moved to the drive first. |
| Drive unplugged mid-run | Writes to the drive fail, so the rest goes to the server and moves over once the drive is back. |

- **How files move:** each one is copied, checked for size, and only then deleted from the server. Nothing is ever deleted on the drive.
- **Two copies:** `KEEP_SERVER_COPY=true` keeps a full copy on the server as well.
- **Move only:** `PUSH_ONLY=true` moves waiting files to the drive without contacting CompanyCam.
- **Unplugged-drive safety:** with the drive missing, Docker gives the container an empty stand-in folder where the drive should be. The exporter detects it, because the folder is on the server's own disk or is far too small, and never treats it as the drive. A real drive under 32 GB needs `USB_MIN_DISK_GB` lowered.
- **Check the drive path once:** after you first plug the drive in, run `ls /volumeUSB1` over SSH. If DSM shows the drive somewhere other than `/volumeUSB1/usbshare` (for example `usbshare1-2`), update `USB_PATH` to match.

## Disk space

The exporter never fills a disk. It keeps a reserve free on each one and stops cleanly before reaching it.

| Check | What happens |
|---|---|
| Before each project, and before every photo or document | If the disk being written to is down to its reserve, the run stops. |
| A write fails because the disk is full | The half-written file is deleted, and the run stops. |
| Before pushing waiting files to the drive | If they won't fit and still leave the reserve, nothing is moved. The files stay on the server, and the page says how much room is needed. |

When it stops for space, the status page turns red (**Out of disk space**) with the reason. Nothing is lost. Free up space, and it tries again at the next check (or press **Check again now**).

| Setting | Default | Meaning |
|---|---|---|
| USB drive reserve | 10% | Share of the drive always left free. **Set it on the status page.** It's saved and applies right away, even mid-run. `USB_MIN_FREE_PERCENT` sets only the starting value. Allowed: 1–50%. |
| `SERVER_MIN_FREE_GB` | 50 | Free space always left on the SoFlo server, to protect your other stacks. |

## Final pass before cancelling CompanyCam

Once the crew has stopped using CompanyCam, make sure the Project limit is `0`, then press **Re-check all projects** on the status page. It re-scans every project once. Files already saved aren't downloaded again. It turns itself off only if the pass gets all the way through. Check that `_EXPORT_SUMMARY.md` says **No download problems** before you cancel.

## How long it takes

API calls are capped at about 200 a minute, below CompanyCam's limit. Each photo costs 2 calls for its tags and comments, and photo downloads come from CompanyCam's CDN in parallel. Rough guide: 10,000 photos ≈ 1.5–2 hours for the first run. Later cycles take minutes. `PHOTO_DETAILS=false` skips per-photo tags and comments and is much faster, but you lose those notes.

## Settings (Dockhand Environment Variables)

| Variable | Default | What it does |
|---|---|---|
| `COMPANYCAM_TOKEN` | required | API token |
| `EXPORT_PATH` | `/volume1/docker/companycam-export/export` | Server holding folder (create it first) |
| `USB_PATH` | blank | USB drive path; blank = server only |
| `CHECK_EVERY_MINUTES` | 30 | Time between cycles |
| `PHOTO_DETAILS` | true | Fetch each photo's tags and comments |
| `INCLUDE_ANNOTATED` | true | Also save marked-up copies |
| `INCLUDE_DELETED` | true | Export deleted projects into `Deleted Projects/` |
| `KEEP_SERVER_COPY` | false | Keep a full copy on the server as well as the drive |
| `PUSH_ONLY` | false | Just move waiting files to the drive |
| `USB_SUBDIR` | CompanyCam-Export | Folder created on the drive |
| `WAIT_FOR_USB_MINUTES` | 0 | Keep at 0; the drive is re-checked every cycle instead |
| `USB_MIN_FREE_PERCENT` | 10 | Starting USB reserve (then set on the status page) |
| `SERVER_MIN_FREE_GB` | 50 | Server reserve |
| `UI_PORT` | 8484 | Status page port |
| `UI_PASSWORD` | blank | Status page password (user `soflo`) |
| `DRY_RUN` | false | Build folders and notes only, download nothing |
| `PROJECT_IDS` | | Comma-separated project IDs only |
| `PROJECT_QUERY` | | Only projects matching a name/address search |
| `API_RATE_PER_MIN` | 200 | API pace (CompanyCam allows ~240 GET/min) |
| `DOWNLOAD_WORKERS` | 6 | Parallel photo downloads |

The project limit and re-check aren't environment variables any more (since 1.6). Set them on the status page.

## Notes

- Uses CompanyCam's REST API (`https://api.companycam.com/v2`). CompanyCam is retiring this legacy API in 2027, so run the export well before then. If they change the base URL, set `COMPANYCAM_API_BASE`.
- The token is only sent to the CompanyCam API host, never to the photo CDN.

License: MIT

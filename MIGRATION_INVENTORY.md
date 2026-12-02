# Migration Inventory — Factory → Linux VPS

Everything the factory needs that is **not** in git, plus the environment facts
needed to stand it up on a Linux host.

Compiled 2026-12-02 from the Windows/WSL machine at `C:\daily sites\factory`.
Audited at commit `34b6147` (branch `feat/deslop-publish-gate`).

> **No secret values appear in this file.** Environment variables are listed by
> name only. The values live in `.env` and `secrets/`, both gitignored, and must
> be moved out-of-band (see [Transfer checklist](#transfer-checklist)).

---

## 1. Files not in git that the factory requires

| Path | Why it's absent | Required? | How to move it |
|---|---|---|---|
| `.env` | gitignored (`.env`) | **Yes — blocking** | Out-of-band secret transfer. 34 assignments, 32 unique keys. |
| `secrets/gsc-service-account.json` | gitignored (`secrets/`) | Yes, for GSC monitoring | Out-of-band. Google service-account JSON, 2409 bytes. |
| `windows-requirements.txt` | **silently gitignored by the blanket `*.txt` rule** | Yes — it is the only record of exact installed versions | See [§4](#4-installed-packages). Re-encode: it is UTF-16LE, not UTF-8. |
| `.claude/` | gitignored | No — tooling config only | Optional. |
| `pipeline/failed_publishes/lamphill/` | gitignored | Only if you want to retry those publishes | Inspect before discarding. |
| `pipeline/batches/*.json` (8 files) | gitignored as of `4e514f2` | No — abandoned state, see [§6](#6-abandoned-batch-state) | Discard. |
| `prospect.txt` | gitignored by `*.txt` | No — **file is empty (0 lines)** | Discard. |

### ⚠ The `*.txt` gitignore trap

`.gitignore` line 46 is a blanket `*.txt`. `requirements.txt` is tracked only
because it was added *before* that rule existed — already-tracked files ignore
`.gitignore`. Any **new** `.txt` added on the VPS will vanish silently. Consider
narrowing the rule or adding `!requirements.txt` / `!*-requirements.txt`.

---

## 2. Environment variables (names only)

32 unique keys from `.env`. Grouped by subsystem.

**Core model + database — blocking**
- `ANTHROPIC_API_KEY`
- `OPENAI_API_KEY` — embeddings only (`linking/embeddings.py`)
- `SUPABASE_URL`
- `SUPABASE_SERVICE_KEY`
- `FACTORY_API_KEY` — authenticates the factory to site-empire's admin API
- `SITE_EMPIRE_URL` — publish target; defaults to `https://site-empire.vercel.app`

**Research / search**
- `TAVILY_API_KEY`
- `BRAVE_API_KEY`
- `RESEARCH_SEARCH_PROVIDER`

**Media (hero images + object storage)**
- `UNSPLASH_ACCESS_KEY`
- `UNSPLASH_SECRET_KEY`
- `R2_ACCOUNT_ID`
- `R2_ACCESS_KEY_ID`
- `R2_SECRET_ACCESS_KEY`
- `R2_BUCKET_NAME`
- `R2_PUBLIC_URL` — has a hardcoded default in `media/storage.py:26`

**Provisioning: Vercel + DNS**
- `VERCEL_TOKEN`
- `VERCEL_PROJECT_ID`
- `VERCEL_TEAM_ID`
- `NAMECHEAP_API_KEY`
- `NAMECHEAP_API_USER`
- `NAMECHEAP_USERNAME`
- `NAMECHEAP_CLIENT_IP` — **see the IP-allowlist warning below**
- `NAMECHEAP_SANDBOX`

**SEO + monitoring**
- `BING_WEBMASTER_API_KEY`
- `GSC_SERVICE_ACCOUNT_JSON` — a *path*, relative: `./secrets/gsc-service-account.json`
- `GSC_ALERT_SLACK_WEBHOOK`
- `HEALTH_SLACK_WEBHOOK`
- `HEALTH_CONTENT_MARKER` — **currently empty**

**Paths + behaviour**
- `CONTENT_ROOT` — relative, `sites`. **Declared twice in `.env` (lines 9 and 26)**; `python-dotenv` keeps the last. Deduplicate.
- `DEPOSIT_MODE` — `api` | `api+disk` | `disk`, default `api`
- `DEPOSIT_FAILED_DIR` — relative, `pipeline/failed_publishes`
- `OBSIDIAN_VAULT_PATH` — **currently empty**, so the Obsidian write in `health_monitor.py:271` is skipped. Windows-only concept; leave empty on the VPS.

### ⚠ `NAMECHEAP_CLIENT_IP` will break on the VPS

Namecheap's API authorises by **source-IP allowlist**. Moving hosts changes the
egress IP, so DNS provisioning fails until you both add the VPS IP in the
Namecheap dashboard *and* update this variable. This is the single most likely
silent breakage of the migration.

### Variables that exist only locally

GitHub Actions is configured with **9** secrets; `.env` has **32** keys. These
subsystems have therefore only ever run from this workstation and need env
provisioning on the VPS:

Unsplash, R2, Vercel, Namecheap, Tavily, Brave, OpenAI.

Actions secrets currently defined:
`ANTHROPIC_API_KEY`, `BING_WEBMASTER_API_KEY`, `FACTORY_API_KEY`,
`GOOGLE_SERVICE_ACCOUNT_JSON`, `GSC_ALERT_SLACK_WEBHOOK`,
`HEALTH_SLACK_WEBHOOK`, `SITE_EMPIRE_URL`, `SUPABASE_SERVICE_KEY`,
`SUPABASE_URL`.

**Name mismatch to reconcile:** Actions injects `GOOGLE_SERVICE_ACCOUNT_JSON`
(JSON contents) while the code reads `GSC_SERVICE_ACCOUNT_JSON` (a file path).

---

## 3. Language runtimes

| Runtime | This machine | GitHub Actions | Recommended on VPS |
|---|---|---|---|
| Python | Windows interpreter, version not recoverable (`python.exe` is not at the standard `AppData\Local\Programs\Python` path). WSL has 3.14.4 with **no factory deps installed** — the factory has never run under WSL. | **`3.11`**, pinned in all 7 workflows | **3.11**, to match the only environment that is version-controlled and known-good |
| Node | v22.22.3 (WSL, at `~/.local/bin/node`), npm 10.9.8 | not installed by any workflow | Any Node 18+ |

**Node has no dependencies.** `pipeline/deslop/slop.mjs` imports only
`node:fs` and `node:path`. There is no `package.json` and no `node_modules`
anywhere in the repo — nothing to install.

Python 3.14 is a deliberate thing to avoid: several pinned wheels in §4
(`numba`/`llvmlite`, `psycopg-binary`, `lxml`) commonly lack 3.14 builds.

---

## 4. Installed packages

### Use this (tracked, 12 direct deps) — `requirements.txt`

```
anthropic>=0.39.0,<1.0.0          python-frontmatter>=1.0.0,<2.0.0
python-dotenv>=1.0.0,<2.0.0       requests>=2.31.0,<3.0.0
pyyaml>=6.0,<7.0                  google-api-python-client>=2.100.0,<3.0.0
tavily-python>=0.3.0,<1.0.0       google-auth>=2.20.0,<3.0.0
dnspython>=2.4.0,<3.0.0           supabase>=2.0.0,<3.0.0
boto3>=1.28.0,<2.0.0              pillow>=10.0.0,<11.0.0
```

### ⚠ One real version conflict

`requirements.txt` pins `pillow>=10.0.0,<11.0.0`, but the working environment
runs **`pillow==12.1.1`** — two majors ahead and outside the declared range. A
clean VPS install from `requirements.txt` gets Pillow 10.x, which is *not* the
version this code has been exercised against. Decide deliberately: either widen
the pin to match reality or confirm the media code works on 10.x.

Every other direct dependency's installed version satisfies its range.

### Do **not** replay `windows-requirements.txt` wholesale

It is a `pip freeze` of a **shared global Windows interpreter**, 133 packages,
and most are unrelated to the factory — `yfinance`, `TA-Lib`, `ib-insync`,
`ib_async`, `pandas-ta`, `eventkit` (trading); `yt-dlp`,
`youtube-transcript-api` (media); `matplotlib`, `plotly`, `scipy`, `numba`,
`pyiceberg` (analysis). It also contains `win32_setctime`, which is
Windows-only and will not install on Linux.

Its value is as a **version reference**. Observed versions of the deps that
matter:

```
anthropic==0.84.0                 supabase==2.29.0
python-dotenv==1.2.1              postgrest==2.29.0
PyYAML==6.0.3                     realtime==2.29.0
tavily-python==0.7.22             storage3==2.29.0
python-frontmatter==1.1.0         supabase-auth==2.29.0
requests==2.32.5                  supabase-functions==2.29.0
google-api-python-client==2.194.0 boto3==1.42.97 / botocore==1.42.97
google-auth==2.49.2               pillow==12.1.1   ← conflicts, see above
dnspython==2.8.0                  pytest==9.0.2 / pytest-cov==7.0.0
```

Remember to convert the encoding before reading it anywhere:
`iconv -f UTF-16LE -t UTF-8 windows-requirements.txt`.

---

## 5. Hardcoded Windows / `/mnt/c` paths

**None in tracked source.** A sweep of all tracked `.py`, `.mjs`, `.js`,
`.yaml`, `.yml`, `.json`, `.md`, `.sh` files for drive letters, backslash
paths, and `/mnt/c/` returned only `https://` URLs. All filesystem locations
are env-driven or repo-relative. The code is portable as written.

Two platform notes that are *not* in the source:

1. **The repo's current location contains a space** — `/mnt/c/daily sites/factory`.
   Check out to a space-free path on the VPS (e.g. `/srv/factory`) so naive
   unquoted shell interpolation can't bite.
2. **Line endings are now pinned.** `.gitattributes` (`* text=auto eol=lf`,
   commit `1d4eb43`) was added because Git for Windows runs `autocrlf=true`,
   which made WSL see a 4380-line phantom CRLF diff across 12 files. A fresh
   clone on Linux is LF throughout.

---

## 6. Scheduled jobs

**There are no local scheduled jobs.** Verified: no WSL `crontab` for `joend`,
no factory-related systemd timer, and no Windows Task Scheduler entry whose
action references the factory, `python`, or `.py`.

All scheduling is **GitHub Actions**, already in git under `.github/workflows/`.
Nothing to migrate — but decide whether the VPS *replaces* these or runs
alongside them, because double-running would duplicate published articles.

| Workflow | Schedule (UTC) |
|---|---|
| `bing-reconcile.yml` | `*/15 * * * *` — every 15 min |
| `factory-health-check.yml` | `0 5 * * *` |
| `factory-scheduled.yml` | `0 6 * * *` submit · `0 9 * * *` collect+deposit · `0 12 * * *` stragglers |
| `gsc-monitoring.yml` | `0 8 * * *` daily · `0 9 * * 1` weekly |
| `factory-batch-submit.yml` | manual (`workflow_dispatch`) |
| `factory-batch-collect.yml` | manual (`workflow_dispatch`) |
| `validate-configs.yml` | manual + push triggers |

### Abandoned batch state

`pipeline/batches/` holds 8 records, all `status: submitted`, all stamped
`2026-11-20T17:0x–17:3x` — two articles each across `research`, `planning`,
`write`, `qa`. They are the residue of a `batch_validate.py` run that never
completed (its poll loop times out after ~2h). Nothing in flight; safe to
discard. Now gitignored.

---

## 7. Files and directories outside this repo

| Location | Relationship | Action |
|---|---|---|
| `/mnt/c/daily sites/site-empire/` | **Sibling git repo** → `github.com/joendrsn-design/site-empire.git`. The Next.js publish target the factory deposits into over the API. | Separate migration. **Has unpushed work — see warning.** |
| `/mnt/c/daily sites/social/` | Sibling git repo → `github.com/joendrsn-design/daily-social.git` | Clean and fully pushed. |
| `./sites/` (`CONTENT_ROOT`) | Disk-deposit target. **Does not currently exist** — only created when `DEPOSIT_MODE` includes `disk`; the default `api` never touches it. | Nothing to move. |
| `./pipeline/failed_publishes/lamphill/` | Publish-failure quarantine for retry | Inspect, then move or discard. |
| `./logs/` | gitignored; does not currently exist | Nothing to move. |
| `./pipeline/{topics,research,plans,articles,qa,write,planning,research_vault}/` | gitignored generated working dirs | Recreated at runtime by `ensure_dirs()`. |
| Obsidian vault | `OBSIDIAN_VAULT_PATH` is empty, so never read or written | Nothing to move. |

### ⚠ `site-empire` is not fully on GitHub

Outside this task's scope, but directly against the "everything on this disk is
on GitHub" goal. At audit time `site-empire` had **2 unpushed commits**, **a
stash**, and uncommitted edits across at least 8 files including five
`app/api/daily/*` routes. Secure it before decommissioning this machine.

The factory repo itself is fully durable: zero commits exist only locally.

---

## Transfer checklist

Ordered, with the non-obvious failure modes called out.

1. `git clone https://github.com/joendrsn-design/factory.git /srv/factory` — space-free path.
2. Install **Python 3.11** (not the system 3.14) and create a dedicated venv. The factory has only ever run against a shared global interpreter; a venv is the chance to fix that.
3. `pip install -r requirements.txt`, then resolve the **Pillow** conflict in §4.
4. Install **Node 18+**. No npm install needed.
5. Copy `.env` out-of-band. Deduplicate `CONTENT_ROOT`. Leave `OBSIDIAN_VAULT_PATH` empty.
6. Copy `secrets/gsc-service-account.json` out-of-band; `chmod 600`.
7. **Add the VPS egress IP to the Namecheap API allowlist and update `NAMECHEAP_CLIENT_IP`.** Provisioning fails silently otherwise.
8. Reconcile `GOOGLE_SERVICE_ACCOUNT_JSON` vs `GSC_SERVICE_ACCOUNT_JSON`.
9. Decide: does the VPS replace the GitHub Actions cron, or run beside it? Disable the overlapping workflows before the first VPS run — concurrent submit/collect would double-publish.
10. Smoke-test against a **non-live** site before anything touches production. `config/sites/dailyaristotle.yaml` with `auto_publish=False` is what `batch_validate.py` already targets; results land in `pending_review`.
11. Narrow the `*.txt` gitignore rule so future `.txt` files aren't lost silently.

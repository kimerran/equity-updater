# Homeowner Equity Update Generator

A production-grade pipeline that reads homeowner data from Google Sheets, calculates equity metrics, generates personalized messages via the OpenAI API, and writes enriched results back — with async concurrency, retry logic, validation, and multiple output formats.

## Architecture

```
┌─────────────────────┐
│   Google Sheet      │   Sheet1: Name, Property Value, Mortgage Balance
│   (source)          │
└────────┬────────────┘
         │  gspread + service account
         ▼
┌─────────────────────┐
│   Validate          │   Pydantic models — bad rows skipped, not fatal
│   (HomeownerInput)  │
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│   Calculate Equity  │   equity, equity %, LTV ratio, tier classification
│   (EquityResult)    │   Bronze < 20% │ Silver < 50% │ Gold < 80% │ Platinum
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│   OpenAI (async)    │   Semaphore-controlled concurrency
│   + tenacity retry  │   Exponential back-off on failure
└────────┬────────────┘
         │
         ▼
┌─────────────────────┐
│   Output            │   Google Sheet (default) │ CSV │ JSON
│   + Pipeline Summary│   Audit trail with stats, cost, timestamp
└─────────────────────┘
```

## Quick Start

```bash
# 1. Install all dependencies  (pyproject.toml is the Python equivalent of package.json)
pip install -e ".[dev]"
# or via make:
make install-dev

# 2. Configure
cp .env.example .env    # fill in your keys

# 3. Dry run (no API calls, no output written)
make dry-run
# or: python3 equity_updater.py --dry-run

# 4. Run for real
make run
# or: python3 equity_updater.py

# 5. Run tests
make test
```

### Available make commands

| Command | Description |
|---|---|
| `make install` | Install runtime dependencies only |
| `make install-dev` | Install runtime + dev dependencies (pytest, mypy, ruff) |
| `make test` | Run the test suite |
| `make lint` | Lint with ruff |
| `make typecheck` | Type-check with mypy |
| `make dry-run` | Run pipeline without API calls or output |
| `make run` | Run the full pipeline |

## Google Authentication Setup

The script supports **three** authentication methods. Pick the one that fits your environment.

### Shared first steps (all methods)

**1. Create or select a Google Cloud project** at [console.cloud.google.com](https://console.cloud.google.com).

**2. Enable APIs** — go to **APIs & Services → Library** and enable both:
- **Google Sheets API**
- **Google Drive API**

**3. Get your Spreadsheet ID** — from the sheet's URL, copy the string between `/d/` and `/edit`:

```
https://docs.google.com/spreadsheets/d/1aBcDeFgHiJkLmNoPqRsTuVwXyZ/edit
                                       └──────── this part ────────┘
```

Then choose an auth method below:

---

### Option A — OAuth Desktop Flow ⭐ Recommended

**Best for: personal machines, orgs that block service account keys.**

This opens a browser window and lets you sign in with your own Google account. No service account needed.

**1. Create OAuth credentials**

In the Cloud Console, go to **APIs & Services → Credentials → + Create Credentials → OAuth client ID**.
- If prompted, configure the **OAuth consent screen** first (choose "Internal" if available, or "External" and add yourself as a test user).
- Application type: **Desktop app**.
- Download the JSON file and save it as `credentials.json` in your project directory.

**2. Install the extra auth library**

```bash
pip install google-auth-oauthlib
```

**3. Run the script**

```bash
export AUTH_METHOD=oauth
export OPENAI_API_KEY="sk-..."
export SPREADSHEET_ID="1aBcDeFgHiJkLmNoPqRsTuVwXyZ"

python equity_updater.py --auth oauth --dry-run
```

On first run, a browser window opens to sign in. After you authorize, a `token.json` is cached locally so subsequent runs are automatic.

> No need to share the sheet — you're authenticating as yourself, and you already have access.

---

### Option B — Application Default Credentials (gcloud CLI)

**Best for: developers who already have the `gcloud` CLI installed.**

```bash
# One-time login
gcloud auth application-default login \
  --scopes="https://www.googleapis.com/auth/spreadsheets,https://www.googleapis.com/auth/drive"

# Run
export AUTH_METHOD=adc
export OPENAI_API_KEY="sk-..."
export SPREADSHEET_ID="1aBcDeFgHiJkLmNoPqRsTuVwXyZ"

python equity_updater.py --auth adc --dry-run
```

No extra files needed — `gcloud` stores the credentials for you.

---

### Option C — Service Account Key File

**Best for: CI/CD, servers, automation — if your org allows key creation.**

> ⚠️ Many organizations block this with the `iam.disableServiceAccountKeyCreation` org policy. If you see that error, use Option A or B instead.

**1. Create a service account** — go to **APIs & Services → Credentials → + Create Credentials → Service Account**. Name it (e.g. `equity-updater`).

**2. Download the key** — click into the service account → **Keys** tab → **Add Key → Create New Key → JSON**. Save as `service_account.json`.

**3. Share the sheet** — find `"client_email"` in the JSON:

```
equity-updater@your-project.iam.gserviceaccount.com
```

Go to your Google Sheet → **Share** → paste that email → grant **Editor** access.

**4. Run**

```bash
export GOOGLE_APPLICATION_CREDENTIALS="service_account.json"
export OPENAI_API_KEY="sk-..."
export SPREADSHEET_ID="1aBcDeFgHiJkLmNoPqRsTuVwXyZ"

python equity_updater.py --dry-run
```

> **Common gotcha:** If you skip the sharing step, you'll get a `403 Permission Denied`. The service account email *must* have Editor access to the sheet.

## Source Sheet Format

| Name          | Property Value | Mortgage Balance |
|---------------|----------------|------------------|
| Alice Johnson | $520,000       | $310,000         |
| Bob Smith     | 385000         | 290000           |
| Carol Lee     | $710,000       | $150,000         |

Currency symbols, commas, and raw numbers are all accepted.

## CLI Options

```
Usage: equity_updater.py [OPTIONS]

Options:
  --dry-run                          Calculate equity without calling OpenAI
  --limit INTEGER                    Process only first N rows (great for testing)
  --output-format [sheet|csv|json]   Override output destination
  --output-path TEXT                 File stem for csv/json output
  --concurrency INTEGER              Max parallel OpenAI requests
  --auth [service_account|oauth|adc] Google auth method (default: service_account)
  --log-json                         Structured JSON logs (for Datadog/ELK)
  -h, --help                         Show this message and exit
```

## Output Sheet

The "Equity Updates" tab includes all computed fields plus the AI-generated message:

| Name | Property Value | Mortgage Balance | Equity | Equity % | LTV Ratio | Tier | Personalized Message | Generated At |
|------|---------------|-----------------|--------|----------|-----------|------|---------------------|-------------|
| Alice Johnson | $520,000 | $310,000 | $210,000 | 40.4% | 59.6% | Silver | Hi Alice! ... | 2026-03-20T... |

A **Pipeline Summary** block is appended with aggregate stats, tier breakdown, cost estimate, and the model used.

## Design Decisions

| Decision | Why |
|---|---|
| **Multi-auth (OAuth / ADC / SA)** | Many orgs block SA key creation. OAuth desktop flow + token caching works everywhere. |
| **Pydantic models** | Catch bad data at the boundary, not deep in the pipeline. Free serialisation. |
| **Async + semaphore** | 5× faster than sequential; semaphore prevents rate-limit storms. |
| **tenacity retry** | Transient OpenAI errors shouldn't kill a 500-row batch. |
| **pydantic-settings** | Single source of truth: `.env` → env vars → code defaults. Twelve-factor. |
| **Click CLI** | `--dry-run` and `--limit` make iteration safe. `--output-format` decouples I/O. |
| **CSV / JSON fallback** | Pipeline still works without Google credentials (CI, local dev). |
| **Tier classification + LTV** | Shows domain awareness beyond "subtract two numbers". |
| **Cost estimation** | Responsible engineering — no surprise invoices. |
| **Structured logging** | Production systems need machine-parseable logs. |

## Testing

```bash
# Unit tests
make test
# or: python3 -m pytest test_equity_updater.py -v

# With coverage
python3 -m pytest test_equity_updater.py -v --cov=equity_updater --cov-report=term-missing

# Type checking
make typecheck

# Linting
make lint
```

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `AUTH_METHOD` | `service_account` | `service_account` / `oauth` / `adc` |
| `GOOGLE_APPLICATION_CREDENTIALS` | `service_account.json` | Path to service account key (service_account mode) |
| `OAUTH_CREDENTIALS_FILE` | `credentials.json` | Path to OAuth client ID file (oauth mode) |
| `OAUTH_TOKEN_FILE` | `token.json` | Cached OAuth token (oauth mode, auto-generated) |
| `SPREADSHEET_ID` | — | Google Sheet ID (from URL) |
| `SPREADSHEET_NAME` | — | Alternative: open sheet by title |
| `SOURCE_SHEET` | `Sheet1` | Input tab name |
| `OUTPUT_SHEET` | `Equity Updates` | Output tab name |
| `OPENAI_API_KEY` | — | OpenAI API key |
| `OPENAI_MODEL` | `gpt-4o-mini` | Model for message generation |
| `MAX_CONCURRENT_REQUESTS` | `5` | Async concurrency limit |
| `OUTPUT_FORMAT` | `sheet` | `sheet` / `csv` / `json` |
| `LOG_JSON` | `false` | Structured JSON logging |

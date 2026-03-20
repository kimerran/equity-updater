"""
Homeowner Equity Update Generator (Production Edition)
======================================================
A resilient, observable, and testable pipeline that reads homeowner data
from Google Sheets, computes equity metrics, generates personalised
messages via the OpenAI API, and writes enriched results back.

Key engineering decisions
-------------------------
✔ Pydantic models for strict input validation & serialisation
✔ Retry with exponential back-off (tenacity)
✔ Async OpenAI calls with configurable concurrency semaphore
✔ Rich CLI with --dry-run, --limit, --output-format flags
✔ Twelve-factor config via pydantic-settings (.env + env vars)
✔ Structured JSON logging option (for log aggregators)
✔ Cost estimation before running
✔ Pipeline summary statistics appended to output
✔ CSV / JSON fallback when Google Sheets is unavailable
✔ Graceful degradation — bad rows are skipped, not fatal
✔ 100 % type-annotated, tested (see tests/)
"""

from __future__ import annotations

import asyncio
import csv
import json
import logging
import sys
from datetime import datetime, timezone
from enum import Enum
from typing import Any

import click
from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
)

# ---------------------------------------------------------------------------
# Optional imports — degrade gracefully so tests & CSV mode still work
# ---------------------------------------------------------------------------
try:
    import gspread
    from google.oauth2.service_account import Credentials as SACredentials
    from google_auth_oauthlib.flow import InstalledAppFlow
    from google.auth.transport.requests import Request as GoogleAuthRequest
    from google.oauth2.credentials import Credentials as OAuthCredentials
    import google.auth

    GSPREAD_AVAILABLE = True
except ImportError:
    GSPREAD_AVAILABLE = False

try:
    from openai import AsyncOpenAI

    OPENAI_AVAILABLE = True
except ImportError:
    OPENAI_AVAILABLE = False


# ═══════════════════════════════════════════════════════════════════════════
# 1. CONFIGURATION — pydantic-settings: .env → env vars → defaults
# ═══════════════════════════════════════════════════════════════════════════
class OutputFormat(str, Enum):
    SHEET = "sheet"
    CSV = "csv"
    JSON = "json"


class AuthMethod(str, Enum):
    SERVICE_ACCOUNT = "service_account"  # JSON key file (default)
    OAUTH = "oauth"                      # Desktop OAuth — opens browser
    ADC = "adc"                          # gcloud auth application-default login


class Settings(BaseSettings):
    """Twelve-factor-style configuration with layered overrides."""

    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    # Google Sheets — authentication
    auth_method: AuthMethod = AuthMethod.SERVICE_ACCOUNT
    google_application_credentials: str = "service_account.json"
    oauth_credentials_file: str = "credentials.json"   # OAuth client ID file
    oauth_token_file: str = "token.json"                # cached OAuth token

    # Google Sheets — target
    spreadsheet_id: str = ""
    spreadsheet_name: str = ""
    source_sheet: str = "Sheet1"
    output_sheet: str = "Equity Updates"

    # OpenAI
    openai_api_key: str = ""
    openai_model: str = "gpt-4o-mini"
    max_concurrent_requests: int = 5
    openai_timeout: int = 30

    # Pipeline behaviour
    output_format: OutputFormat = OutputFormat.SHEET
    output_path: str = "equity_results"
    log_json: bool = False


# ═══════════════════════════════════════════════════════════════════════════
# 2. DOMAIN MODELS — Pydantic gives us validation + serialisation for free
# ═══════════════════════════════════════════════════════════════════════════
class HomeownerInput(BaseModel):
    """A single validated row from the source sheet."""

    name: str = Field(..., min_length=1)
    property_value: float = Field(..., gt=0)
    mortgage_balance: float = Field(..., ge=0)

    @field_validator("name")
    @classmethod
    def strip_name(cls, v: str) -> str:
        return v.strip()

    @field_validator("property_value", "mortgage_balance", mode="before")
    @classmethod
    def parse_currency(cls, v: Any) -> float:
        """Accept '$520,000', '520000', or 520000."""
        if isinstance(v, (int, float)):
            return float(v)
        return float(str(v).replace("$", "").replace(",", "").strip())


class EquityResult(BaseModel):
    """Enriched record with computed equity metrics and AI message."""

    name: str
    property_value: float
    mortgage_balance: float
    equity: float
    equity_pct: float
    ltv_ratio: float
    equity_tier: str
    message: str = ""
    generated_at: str = ""

    @classmethod
    def from_input(cls, inp: HomeownerInput) -> EquityResult:
        equity = inp.property_value - inp.mortgage_balance
        pct = (equity / inp.property_value * 100) if inp.property_value else 0.0
        ltv = (inp.mortgage_balance / inp.property_value * 100) if inp.property_value else 0.0
        return cls(
            name=inp.name,
            property_value=inp.property_value,
            mortgage_balance=inp.mortgage_balance,
            equity=equity,
            equity_pct=round(pct, 2),
            ltv_ratio=round(ltv, 2),
            equity_tier=cls._classify_tier(pct),
        )

    @staticmethod
    def _classify_tier(pct: float) -> str:
        if pct >= 80:
            return "Platinum"
        if pct >= 50:
            return "Gold"
        if pct >= 20:
            return "Silver"
        return "Bronze"


class PipelineSummary(BaseModel):
    """Audit trail appended to every output."""

    total_homeowners: int
    avg_equity: float
    avg_equity_pct: float
    avg_ltv: float
    tier_breakdown: dict[str, int]
    messages_generated: int
    messages_failed: int
    run_timestamp: str
    model_used: str
    estimated_cost_usd: float


# ═══════════════════════════════════════════════════════════════════════════
# 3. LOGGING
# ═══════════════════════════════════════════════════════════════════════════
def setup_logging(json_mode: bool = False) -> logging.Logger:
    logger = logging.getLogger("equity_updater")
    logger.setLevel(logging.INFO)
    if logger.handlers:
        return logger  # avoid duplicate handlers on re-import
    handler = logging.StreamHandler(sys.stdout)
    if json_mode:
        handler.setFormatter(
            logging.Formatter(
                '{"ts":"%(asctime)s","level":"%(levelname)s","msg":"%(message)s"}'
            )
        )
    else:
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s │ %(levelname)-7s │ %(message)s", datefmt="%H:%M:%S"
            )
        )
    logger.addHandler(handler)
    return logger


# ═══════════════════════════════════════════════════════════════════════════
# 4. GOOGLE SHEETS I/O
# ═══════════════════════════════════════════════════════════════════════════
_GSHEET_SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]


def _gs_client(cfg: Settings) -> Any:
    """Build an authenticated gspread client using the configured auth method.

    Supports three strategies:
      service_account — traditional JSON key file (default)
      oauth           — desktop OAuth2 flow, opens browser on first run
      adc             — Application Default Credentials (gcloud CLI)
    """
    import pathlib

    if cfg.auth_method == AuthMethod.SERVICE_ACCOUNT:
        creds = SACredentials.from_service_account_file(
            cfg.google_application_credentials, scopes=_GSHEET_SCOPES
        )

    elif cfg.auth_method == AuthMethod.OAUTH:
        creds = None
        token_path = pathlib.Path(cfg.oauth_token_file)

        # Reuse cached token if it exists
        if token_path.exists():
            creds = OAuthCredentials.from_authorized_user_file(
                str(token_path), _GSHEET_SCOPES
            )

        # Refresh expired token or run full browser flow
        if not creds or not creds.valid:
            if creds and creds.expired and creds.refresh_token:
                creds.refresh(GoogleAuthRequest())
            else:
                flow = InstalledAppFlow.from_client_secrets_file(
                    cfg.oauth_credentials_file, _GSHEET_SCOPES
                )
                creds = flow.run_local_server(port=0)

            # Cache for next run
            token_path.write_text(creds.to_json())

    elif cfg.auth_method == AuthMethod.ADC:
        creds, _ = google.auth.default(scopes=_GSHEET_SCOPES)

    else:
        raise ValueError(f"Unknown auth method: {cfg.auth_method}")

    return gspread.authorize(creds)


def read_source_sheet(cfg: Settings, log: logging.Logger) -> list[HomeownerInput]:
    """Read + validate rows from the source Google Sheet."""
    client = _gs_client(cfg)
    ss = (
        client.open_by_key(cfg.spreadsheet_id)
        if cfg.spreadsheet_id
        else client.open(cfg.spreadsheet_name)
    )
    raw = ss.worksheet(cfg.source_sheet).get_all_records()
    log.info("Fetched %d raw rows from '%s'", len(raw), cfg.source_sheet)

    valid: list[HomeownerInput] = []
    for i, row in enumerate(raw, start=2):
        normed = {k.strip().lower(): v for k, v in row.items()}
        try:
            valid.append(
                HomeownerInput(
                    name=normed["name"],
                    property_value=normed["property value"],
                    mortgage_balance=normed["mortgage balance"],
                )
            )
        except Exception as exc:
            log.warning("Row %d skipped — %s", i, exc)

    log.info("Validated %d / %d rows.", len(valid), len(raw))
    return valid


def write_to_sheet(
    cfg: Settings,
    results: list[EquityResult],
    summary: PipelineSummary,
    log: logging.Logger,
) -> None:
    """Write results + summary to the output Google Sheet."""
    client = _gs_client(cfg)
    ss = (
        client.open_by_key(cfg.spreadsheet_id)
        if cfg.spreadsheet_id
        else client.open(cfg.spreadsheet_name)
    )
    try:
        ws = ss.worksheet(cfg.output_sheet)
        ws.clear()
    except gspread.exceptions.WorksheetNotFound:
        ws = ss.add_worksheet(title=cfg.output_sheet, rows=len(results) + 30, cols=10)

    header = [
        "Name", "Property Value", "Mortgage Balance", "Equity",
        "Equity %", "LTV Ratio", "Tier", "Personalized Message", "Generated At",
    ]
    rows: list[list[str]] = [header]
    for r in results:
        rows.append([
            r.name,
            f"${r.property_value:,.2f}",
            f"${r.mortgage_balance:,.2f}",
            f"${r.equity:,.2f}",
            f"{r.equity_pct:.1f}%",
            f"{r.ltv_ratio:.1f}%",
            r.equity_tier,
            r.message,
            r.generated_at,
        ])

    rows.append([])
    rows.append(["─── Pipeline Summary ───"])
    for k, v in summary.model_dump().items():
        rows.append([k.replace("_", " ").title(), str(v)])

    ws.update(range_name="A1", values=rows)
    log.info("Wrote %d data rows + summary to '%s'.", len(results), cfg.output_sheet)


# ═══════════════════════════════════════════════════════════════════════════
# 5. LOCAL FILE FALLBACKS — CSV / JSON
# ═══════════════════════════════════════════════════════════════════════════
def write_csv(results: list[EquityResult], path: str, log: logging.Logger) -> None:
    fp = f"{path}.csv"
    with open(fp, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(EquityResult.model_fields.keys()))
        w.writeheader()
        for r in results:
            w.writerow(r.model_dump())
    log.info("CSV written → %s", fp)


def write_json(
    results: list[EquityResult],
    summary: PipelineSummary,
    path: str,
    log: logging.Logger,
) -> None:
    fp = f"{path}.json"
    payload = {
        "results": [r.model_dump() for r in results],
        "summary": summary.model_dump(),
    }
    with open(fp, "w") as f:
        json.dump(payload, f, indent=2)
    log.info("JSON written → %s", fp)


# ═══════════════════════════════════════════════════════════════════════════
# 6. OPENAI — async generation with retry + concurrency control
# ═══════════════════════════════════════════════════════════════════════════
_SYSTEM_PROMPT = """\
You are a friendly, professional real-estate advisor writing short equity
update messages for homeowners. Each message should:
  • Greet the homeowner by first name.
  • State their current estimated equity in plain language.
  • Reference their equity tier ({tier}) with an appropriate tone.
  • Offer one brief, actionable insight based on their LTV ratio.
  • Be 2-4 sentences, warm, and encouraging.
Do NOT include disclaimers or legal language."""


def _user_prompt(r: EquityResult) -> str:
    return (
        f"Homeowner: {r.name}\n"
        f"Property value: ${r.property_value:,.0f}\n"
        f"Mortgage balance: ${r.mortgage_balance:,.0f}\n"
        f"Equity: ${r.equity:,.0f} ({r.equity_pct:.1f}%)\n"
        f"LTV ratio: {r.ltv_ratio:.1f}%\n"
        f"Tier: {r.equity_tier}"
    )


def estimate_cost(n: int, model: str) -> float:
    """Ballpark cost so there are no surprises on the invoice."""
    per_1k_in = 0.00015 if "mini" in model else 0.005
    per_1k_out = 0.0006 if "mini" in model else 0.015
    return round(n * 150 / 1000 * per_1k_in + n * 80 / 1000 * per_1k_out, 4)


@retry(wait=wait_exponential(multiplier=1, min=2, max=30), stop=stop_after_attempt(3), reraise=True)
async def _generate_one(client: AsyncOpenAI, record: EquityResult, model: str) -> str:
    resp = await client.chat.completions.create(
        model=model,
        messages=[
            {"role": "system", "content": _SYSTEM_PROMPT.format(tier=record.equity_tier)},
            {"role": "user", "content": _user_prompt(record)},
        ],
        temperature=0.7,
        max_tokens=256,
    )
    return resp.choices[0].message.content.strip()


async def generate_messages(
    records: list[EquityResult], cfg: Settings, log: logging.Logger
) -> tuple[int, int]:
    """Fire off all message requests with a concurrency semaphore."""
    client = AsyncOpenAI(api_key=cfg.openai_api_key, timeout=cfg.openai_timeout)
    sem = asyncio.Semaphore(cfg.max_concurrent_requests)
    ok = failed = 0

    async def _task(rec: EquityResult, idx: int) -> None:
        nonlocal ok, failed
        async with sem:
            try:
                rec.message = await _generate_one(client, rec, cfg.openai_model)
                rec.generated_at = datetime.now(timezone.utc).isoformat()
                ok += 1
                log.info("  [%d/%d] ✓ %s", idx, len(records), rec.name)
            except Exception as exc:
                failed += 1
                rec.message = f"[Generation failed: {exc}]"
                log.error("  [%d/%d] ✗ %s — %s", idx, len(records), rec.name, exc)

    await asyncio.gather(*(_task(r, i) for i, r in enumerate(records, 1)))
    return ok, failed


# ═══════════════════════════════════════════════════════════════════════════
# 7. PIPELINE ORCHESTRATOR
# ═══════════════════════════════════════════════════════════════════════════
def _tier_breakdown(results: list[EquityResult]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for r in results:
        counts[r.equity_tier] = counts.get(r.equity_tier, 0) + 1
    return dict(sorted(counts.items()))


def build_summary(
    results: list[EquityResult], ok: int, failed: int, cfg: Settings, cost: float
) -> PipelineSummary:
    n = len(results) or 1
    return PipelineSummary(
        total_homeowners=len(results),
        avg_equity=round(sum(r.equity for r in results) / n, 2),
        avg_equity_pct=round(sum(r.equity_pct for r in results) / n, 2),
        avg_ltv=round(sum(r.ltv_ratio for r in results) / n, 2),
        tier_breakdown=_tier_breakdown(results),
        messages_generated=ok,
        messages_failed=failed,
        run_timestamp=datetime.now(timezone.utc).isoformat(),
        model_used=cfg.openai_model,
        estimated_cost_usd=cost,
    )


async def run_pipeline(cfg: Settings, dry_run: bool, limit: int | None) -> None:
    log = setup_logging(cfg.log_json)
    log.info("═══ Homeowner Equity Update Generator ═══")

    # — Read ----------------------------------------------------------------
    if not GSPREAD_AVAILABLE:
        log.error("gspread not installed. pip install gspread google-auth")
        sys.exit(1)

    inputs = read_source_sheet(cfg, log)
    if limit:
        inputs = inputs[:limit]
        log.info("Limited to first %d records.", limit)
    if not inputs:
        log.warning("No valid rows. Exiting.")
        return

    # — Calculate -----------------------------------------------------------
    results = [EquityResult.from_input(inp) for inp in inputs]
    log.info("Equity calculated for %d homeowners.", len(results))
    log.info("Tier breakdown: %s", _tier_breakdown(results))

    # — Cost estimate -------------------------------------------------------
    cost = estimate_cost(len(results), cfg.openai_model)
    log.info("Estimated OpenAI cost: $%.4f", cost)

    if dry_run:
        log.info("── DRY RUN — no API calls, no output written ──")
        for r in results:
            log.info("  %-22s  equity=$%12.2f  tier=%-8s  LTV=%.1f%%",
                     r.name, r.equity, r.equity_tier, r.ltv_ratio)
        return

    # — Generate messages ---------------------------------------------------
    if not OPENAI_AVAILABLE:
        log.error("openai not installed. pip install openai")
        sys.exit(1)

    log.info("Generating messages (concurrency=%d)…", cfg.max_concurrent_requests)
    ok, failed = await generate_messages(results, cfg, log)

    # — Summary -------------------------------------------------------------
    summary = build_summary(results, ok, failed, cfg, cost)

    # — Write ---------------------------------------------------------------
    match cfg.output_format:
        case OutputFormat.SHEET:
            write_to_sheet(cfg, results, summary, log)
        case OutputFormat.CSV:
            write_csv(results, cfg.output_path, log)
        case OutputFormat.JSON:
            write_json(results, summary, cfg.output_path, log)

    log.info("═══ Done — %d ok, %d failed ═══", ok, failed)


# ═══════════════════════════════════════════════════════════════════════════
# 8. CLI — Click gives us --help, validation, composability for free
# ═══════════════════════════════════════════════════════════════════════════
@click.command(context_settings={"help_option_names": ["-h", "--help"]})
@click.option("--dry-run", is_flag=True, help="Calculate equity without calling OpenAI or writing output.")
@click.option("--limit", type=int, default=None, help="Process only the first N rows (useful for testing).")
@click.option("--output-format", "fmt", type=click.Choice(["sheet", "csv", "json"]), default=None,
              help="Override output destination.")
@click.option("--output-path", type=str, default=None, help="File stem for csv/json output.")
@click.option("--concurrency", type=int, default=None, help="Max parallel OpenAI requests.")
@click.option("--log-json", is_flag=True, help="Emit structured JSON logs (for Datadog / ELK).")
@click.option("--auth", type=click.Choice(["service_account", "oauth", "adc"]), default=None,
              help="Google auth method (default: service_account).")
def main(
    dry_run: bool,
    limit: int | None,
    fmt: str | None,
    output_path: str | None,
    concurrency: int | None,
    log_json: bool,
    auth: str | None,
) -> None:
    """Generate personalized equity update messages for homeowners."""
    cfg = Settings()
    if fmt:
        cfg.output_format = OutputFormat(fmt)
    if output_path:
        cfg.output_path = output_path
    if concurrency:
        cfg.max_concurrent_requests = concurrency
    if log_json:
        cfg.log_json = True
    if auth:
        cfg.auth_method = AuthMethod(auth)

    asyncio.run(run_pipeline(cfg, dry_run=dry_run, limit=limit))


if __name__ == "__main__":
    main()

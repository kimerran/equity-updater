"""
Tests for the equity updater pipeline.

Run:  pytest tests/ -v
"""

from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from equity_updater import (
    EquityResult,
    HomeownerInput,
    OutputFormat,
    PipelineSummary,
    Settings,
    _tier_breakdown,
    build_summary,
    estimate_cost,
)


# ═══════════════════════════════════════════════════════════════════════════
# HomeownerInput validation
# ═══════════════════════════════════════════════════════════════════════════
class TestHomeownerInput:
    def test_basic_creation(self):
        h = HomeownerInput(name="Alice", property_value=500_000, mortgage_balance=300_000)
        assert h.name == "Alice"
        assert h.property_value == 500_000.0
        assert h.mortgage_balance == 300_000.0

    def test_currency_string_parsing(self):
        h = HomeownerInput(name="Bob", property_value="$520,000", mortgage_balance="$310,000")
        assert h.property_value == 520_000.0
        assert h.mortgage_balance == 310_000.0

    def test_name_stripped(self):
        h = HomeownerInput(name="  Carol  ", property_value=100_000, mortgage_balance=50_000)
        assert h.name == "Carol"

    def test_negative_property_value_rejected(self):
        with pytest.raises(Exception):
            HomeownerInput(name="Bad", property_value=-100, mortgage_balance=0)

    def test_negative_mortgage_rejected(self):
        with pytest.raises(Exception):
            HomeownerInput(name="Bad", property_value=100_000, mortgage_balance=-1)

    def test_empty_name_rejected(self):
        with pytest.raises(Exception):
            HomeownerInput(name="", property_value=100_000, mortgage_balance=0)

    def test_zero_mortgage_allowed(self):
        h = HomeownerInput(name="Paid Off", property_value=400_000, mortgage_balance=0)
        assert h.mortgage_balance == 0.0


# ═══════════════════════════════════════════════════════════════════════════
# EquityResult computation
# ═══════════════════════════════════════════════════════════════════════════
class TestEquityResult:
    def _make(self, value: float, balance: float) -> EquityResult:
        inp = HomeownerInput(name="Test", property_value=value, mortgage_balance=balance)
        return EquityResult.from_input(inp)

    def test_equity_calculation(self):
        r = self._make(500_000, 300_000)
        assert r.equity == 200_000.0

    def test_equity_percentage(self):
        r = self._make(500_000, 300_000)
        assert r.equity_pct == 40.0

    def test_ltv_ratio(self):
        r = self._make(500_000, 300_000)
        assert r.ltv_ratio == 60.0

    def test_tier_bronze(self):
        r = self._make(500_000, 450_000)  # 10% equity
        assert r.equity_tier == "Bronze"

    def test_tier_silver(self):
        r = self._make(500_000, 350_000)  # 30% equity
        assert r.equity_tier == "Silver"

    def test_tier_gold(self):
        r = self._make(500_000, 200_000)  # 60% equity
        assert r.equity_tier == "Gold"

    def test_tier_platinum(self):
        r = self._make(500_000, 50_000)  # 90% equity
        assert r.equity_tier == "Platinum"

    def test_fully_paid_off(self):
        r = self._make(500_000, 0)
        assert r.equity == 500_000.0
        assert r.equity_pct == 100.0
        assert r.ltv_ratio == 0.0
        assert r.equity_tier == "Platinum"

    def test_underwater_mortgage(self):
        """Mortgage exceeds value — equity is negative."""
        r = self._make(300_000, 350_000)
        assert r.equity == -50_000.0
        assert r.equity_pct < 0

    def test_serialisation_roundtrip(self):
        r = self._make(500_000, 200_000)
        r.message = "Hello!"
        data = r.model_dump()
        restored = EquityResult(**data)
        assert restored == r


# ═══════════════════════════════════════════════════════════════════════════
# Tier breakdown helper
# ═══════════════════════════════════════════════════════════════════════════
class TestTierBreakdown:
    def test_counts_tiers(self):
        results = [
            EquityResult.from_input(HomeownerInput(name="A", property_value=500_000, mortgage_balance=450_000)),
            EquityResult.from_input(HomeownerInput(name="B", property_value=500_000, mortgage_balance=300_000)),
            EquityResult.from_input(HomeownerInput(name="C", property_value=500_000, mortgage_balance=300_000)),
        ]
        breakdown = _tier_breakdown(results)
        assert breakdown["Bronze"] == 1
        assert breakdown["Silver"] == 2


# ═══════════════════════════════════════════════════════════════════════════
# Cost estimation
# ═══════════════════════════════════════════════════════════════════════════
class TestCostEstimation:
    def test_mini_model_cheap(self):
        cost = estimate_cost(100, "gpt-4o-mini")
        assert cost < 0.10  # should be pennies

    def test_full_model_more_expensive(self):
        mini = estimate_cost(100, "gpt-4o-mini")
        full = estimate_cost(100, "gpt-4o")
        assert full > mini

    def test_zero_records(self):
        assert estimate_cost(0, "gpt-4o-mini") == 0.0


# ═══════════════════════════════════════════════════════════════════════════
# Pipeline summary
# ═══════════════════════════════════════════════════════════════════════════
class TestBuildSummary:
    def test_summary_values(self):
        results = [
            EquityResult.from_input(HomeownerInput(name="A", property_value=400_000, mortgage_balance=200_000)),
            EquityResult.from_input(HomeownerInput(name="B", property_value=600_000, mortgage_balance=300_000)),
        ]
        cfg = Settings(openai_model="gpt-4o-mini")
        summary = build_summary(results, ok=2, failed=0, cfg=cfg, cost=0.001)

        assert summary.total_homeowners == 2
        assert summary.messages_generated == 2
        assert summary.messages_failed == 0
        assert summary.avg_equity == 250_000.0  # (200k + 300k) / 2
        assert summary.model_used == "gpt-4o-mini"


# ═══════════════════════════════════════════════════════════════════════════
# CSV output (integration-light)
# ═══════════════════════════════════════════════════════════════════════════
class TestCSVOutput:
    def test_writes_valid_csv(self, tmp_path):
        from equity_updater import write_csv

        results = [
            EquityResult.from_input(HomeownerInput(name="A", property_value=500_000, mortgage_balance=200_000)),
        ]
        results[0].message = "Hello A!"
        log = MagicMock()
        write_csv(results, str(tmp_path / "out"), log)
        content = (tmp_path / "out.csv").read_text()
        assert "Hello A!" in content
        assert "name" in content.lower()


class TestJSONOutput:
    def test_writes_valid_json(self, tmp_path):
        from equity_updater import write_json

        results = [
            EquityResult.from_input(HomeownerInput(name="B", property_value=300_000, mortgage_balance=100_000)),
        ]
        results[0].message = "Hello B!"
        cfg = Settings(openai_model="gpt-4o-mini")
        summary = build_summary(results, ok=1, failed=0, cfg=cfg, cost=0.0001)
        log = MagicMock()
        write_json(results, summary, str(tmp_path / "out"), log)
        data = json.loads((tmp_path / "out.json").read_text())
        assert len(data["results"]) == 1
        assert data["summary"]["total_homeowners"] == 1

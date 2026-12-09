"""Export recorded workspace snapshots for the static Weather-Ready demo.

Runs the real backend (live public weather by default, no model key) against a
temporary database, builds a 14-day forecast state for a sample restaurant,
and writes JSON fixtures that the demo build of the frontend serves instead of
calling the API.

Usage:
    PYTHONPATH=src .venv/bin/python scripts/demo/export_demo_fixtures.py \
        [--out frontend/src/demo/fixtures] [--keep-db PATH]
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
from datetime import date, timedelta
from pathlib import Path
from typing import Any

REFERENCE_DATE: date = date.today()
HISTORY_DAYS = 6  # refreshed days before the reference date
ACTUAL_DEVIATIONS = [6, -9, 4, 11, -5]  # recorded actual minus forecast, oldest first
RESTAURANT = {
    "restaurantName": "Corner Table",
    "canonicalAddress": "214 Smith St, Brooklyn, NY 11201",
    "city": "Brooklyn",
    "timezone": "America/New_York",
    "monThu": 82,
    "fri": 118,
    "sat": 126,
    "sun": 96,
    "demandMix": "mixed",
    "patioEnabled": True,
    "patioSeatCapacity": 24,
    "transitRelevance": True,
    "venueRelevance": True,
}
PLAN_OFFSET_DAYS = 2  # Saturday: a private event takes part of the room
PLAN = {"serviceState": "private_event_or_buyout", "plannedTotalCovers": None, "estimatedReductionPct": 30,
        "note": "Private party of 40 in the back room from 6pm."}

BRAND_REPLACEMENTS = [("StormReady V3", "Weather-Ready"), ("StormReady", "Weather-Ready")]


def _configure_env(db_path: Path, source_mode: str) -> None:
    os.environ["STORMREADY_V3_DB_PATH"] = str(db_path)
    os.environ["STORMREADY_V3_SOURCE_MODE"] = source_mode
    os.environ["STORMREADY_V3_BACKGROUND_SUPERVISOR"] = "0"
    os.environ["STORMREADY_V3_ENABLE_SETUP_WEATHER_BASELINE"] = "0"
    for key in list(os.environ):
        if "OPENAI" in key:
            del os.environ[key]


def _rebrand(value: Any) -> Any:
    text = json.dumps(value, default=str)
    for old, new in BRAND_REPLACEMENTS:
        text = text.replace(old, new)
    return json.loads(text)


def _write(out: Path, name: str, payload: Any) -> None:
    path = out / f"{name}.json"
    path.write_text(json.dumps(_rebrand(payload), default=str, separators=(",", ":")))
    print(f"  {path} ({path.stat().st_size // 1024} KB)")


def _card(workspace: dict[str, Any], service_date: date) -> dict[str, Any] | None:
    for card in workspace["dashboard"]["cards"]:
        if card["serviceDate"] == service_date.isoformat():
            return card
    return None


def _weather_phrase(card: dict[str, Any]) -> str:
    weather = card.get("weather") or {}
    condition = str(weather.get("conditionCode") or "").replace("_", " ")
    high, low = weather.get("temperatureHigh"), weather.get("temperatureLow")
    if not condition or high is None or low is None:
        return ""
    return f"{condition}, {round(high)}°/{round(low)}°F"


def _day_answer(card: dict[str, Any]) -> str:
    drivers = [d["label"] for d in card.get("topDrivers", [])[:3]]
    uncertainty = (card.get("majorUncertainties") or [""])[0]
    delta = (card.get("baselineComparison") or {}).get("heroText", "")
    usual = (card.get("baselineComparison") or {}).get("baselineCovers")
    weather_pct = ((card.get("attributionBreakdown") or {}).get("weather_pct") or 0) * 100
    lines = [
        f"**{card['dayLabel']} {card['dateLabel']}:** plan near {card['forecastExpected']} covers "
        f"(range {card['forecastLow']}–{card['forecastHigh']}, {delta}).",
    ]
    detail = []
    if usual:
        detail.append(f"A usual {card['dayLabel']} here is about {usual} covers.")
    phrase = _weather_phrase(card)
    if phrase:
        detail.append(f"Forecast weather is {phrase}, worth about {weather_pct:+.0f}% on its own.")
    if drivers:
        detail.append(f"Main drivers: {', '.join(drivers)}.")
    lines.append(" ".join(detail))
    if uncertainty:
        lines.append(f"Watch: {uncertainty.rstrip('.')}.")
    return "\n\n".join(lines)


def _chat_replies(workspace: dict[str, Any]) -> dict[str, Any]:
    """Template replies built from the exported cards, so numbers match the screens."""
    cards = workspace["dashboard"]["cards"]
    by_day: dict[str, str] = {}
    by_date: dict[str, str] = {}
    for card in cards:
        text = _day_answer(card)
        by_day.setdefault(card["dayLabel"].lower(), text)
        by_date[card["serviceDate"]] = text
    weather_cards = sorted(
        cards, key=lambda c: abs((c.get("attributionBreakdown") or {}).get("weather_pct") or 0), reverse=True
    )[:4]
    weather_lines = [
        f"- **{c['dayLabel']} {c['dateLabel']}** ({_weather_phrase(c)}): "
        f"weather {((c.get('attributionBreakdown') or {}).get('weather_pct') or 0) * 100:+.0f}%, plan near {c['forecastExpected']}"
        for c in weather_cards
    ]
    lowest = min(cards[1:], key=lambda c: (c.get("baselineComparison") or {}).get("deltaPct") or 0)
    seed_question = f"Why is {lowest['dayLabel']} {lowest['dateLabel']} so low?"
    return {
        "byDay": by_day,
        "byDate": by_date,
        "tonight": by_date[cards[0]["serviceDate"]],
        "tomorrow": by_date[cards[1]["serviceDate"]],
        "weather": "Weather moves these nights the most:\n\n" + "\n".join(weather_lines),
        "fallback": (
            "This demo replays answers recorded from the forecast on screen, so I can answer about a "
            "night (\"Why is Saturday higher?\"), tonight, tomorrow, or the weather. In the live app this "
            "conversation is handled by a language model with access to the same forecast data."
        ),
        "seed": [
            {"role": "operator", "content": seed_question},
            {"role": "assistant", "content": by_date[lowest["serviceDate"]]},
        ],
        "suggestions": [
            {"label": "Why is Saturday busier?", "value": "Why is Saturday busier?", "category": "forecast"},
            {"label": "How is weather affecting this week?", "value": "How is weather affecting this week?", "category": "weather"},
            {"label": "What should I plan for tonight?", "value": "What should I plan for tonight?", "category": "forecast"},
        ],
    }


def _snapshot_db(db: Any, db_path: Path, target: Path) -> None:
    db.execute("CHECKPOINT")
    db.close()
    shutil.copy(db_path, target)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="frontend/src/demo/fixtures")
    parser.add_argument("--keep-db", default=None, help="copy the base-state database here")
    parser.add_argument("--source-mode", default="live", help="live (real weather, recorded today) or detailed_mock")
    parser.add_argument("--reference-date", default=None, help="ISO date; defaults to today (required for live weather)")
    args = parser.parse_args()
    global REFERENCE_DATE
    REFERENCE_DATE = date.fromisoformat(args.reference_date) if args.reference_date else date.today()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="wr_demo_"))
    base_db_path = work / "base.duckdb"
    _configure_env(base_db_path, args.source_mode)

    from stormready_v3.api import service as svc
    from stormready_v3.storage.db import Database

    db = Database(db_path=base_db_path)
    db.initialize()
    operator_id = svc.complete_onboarding(db, dict(RESTAURANT))["operatorId"]

    start = REFERENCE_DATE - timedelta(days=HISTORY_DAYS)
    for offset in range(HISTORY_DAYS):
        day = start + timedelta(days=offset)
        workspace = svc.request_refresh_now(db, operator_id, "demo history", reference_date=day)["workspace"]
        if offset < len(ACTUAL_DEVIATIONS):  # leave the night before the reference date unlogged
            card = _card(workspace, day)
            covers = max(0, int(card["forecastExpected"]) + ACTUAL_DEVIATIONS[offset])
            svc.submit_actual_entry(
                db, operator_id,
                {"serviceDate": day.isoformat(), "realizedTotalCovers": covers, "serviceState": "normal_service"},
                reference_date=day + timedelta(days=1),
            )
    svc.request_refresh_now(db, operator_id, "demo reference day", reference_date=REFERENCE_DATE)

    print(f"Exporting fixtures to {out}")
    base = svc.build_workspace(db, operator_id, reference_date=REFERENCE_DATE)
    _write(out, "bootstrap", svc.bootstrap_state(db))
    _write(out, "workspace", base)
    _write(out, "chat", _chat_replies(base))
    if args.keep_db:
        db.execute("CHECKPOINT")
        shutil.copy(base_db_path, args.keep_db)
    _snapshot_db(db, base_db_path, work / "pristine.duckdb")

    due_date = REFERENCE_DATE - timedelta(days=1)
    plan_date = REFERENCE_DATE + timedelta(days=PLAN_OFFSET_DAYS)
    due_forecast = next((m.get("forecastExpected") for m in base["dashboard"]["missingActuals"]
                         if m.get("serviceDate") == due_date.isoformat()), None)

    def run_variant(name: str, log_actual: bool, add_plan: bool) -> None:
        path = work / f"{name}.duckdb"
        shutil.copy(work / "pristine.duckdb", path)
        vdb = Database(db_path=path)
        vdb.initialize()
        response: dict[str, Any] = {}
        if log_actual:
            response = svc.submit_actual_entry(
                vdb, operator_id,
                {"serviceDate": due_date.isoformat(), "realizedTotalCovers": 88, "serviceState": "normal_service",
                 "note": ""},
                reference_date=REFERENCE_DATE,
            )
        if add_plan:
            response = svc.submit_service_plan(
                vdb, operator_id, {"serviceDate": plan_date.isoformat(), **PLAN}, reference_date=REFERENCE_DATE,
            )
        _write(out, f"workspace-{name}", svc.build_workspace(vdb, operator_id, reference_date=REFERENCE_DATE))
        _write(out, f"result-{name}", response.get("result", {}))
        vdb.close()

    run_variant("actual", log_actual=True, add_plan=False)
    run_variant("plan", log_actual=False, add_plan=True)
    run_variant("actual-plan", log_actual=True, add_plan=True)
    _write(out, "meta", {
        "referenceDate": REFERENCE_DATE.isoformat(),
        "operatorId": operator_id,
        "actualDueDate": due_date.isoformat(),
        "actualDueForecast": due_forecast,
        "planDate": plan_date.isoformat(),
    })
    shutil.rmtree(work, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

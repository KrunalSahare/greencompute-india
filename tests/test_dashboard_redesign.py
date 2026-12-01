"""Redesign guarantees: scoped CSS, escaped HTML, honest provenance, one record-count definition, safe comparisons."""
import dataclasses
import json
import re
from datetime import date

import pandas as pd
import pytest

from app.services import dashboard_data as dd
from tests.test_dashboard_data import data as pipeline_data
from tests.test_dashboard_smoke import gold_dir, run_entry, run_page, stubbed


# ---- CSS safety ----------------------------------------------------------------------------------------------------
def test_css_has_no_global_or_attribute_wildcard_selectors():
    with stubbed(gold_dir()):
        from app.components import theme
    css = theme.CSS
    assert "[class*" not in css and "[class^" not in css and "[class$" not in css      # broke Material icon fonts before
    selectors = re.findall(r"([^{}]+)\{", css.split("<style>")[1])
    assert not any(re.search(r"(^|[\s,>+~])\*($|[\s,>+~:\[.])", s) for s in selectors), "universal selector found"
    # font-family is set once on .stApp and inherited; no rule may override it on Streamlit internals
    families = [m.start() for m in re.finditer("font-family", css)]
    assert len(families) == 1 and ".stApp {" in css[css.rfind("\n", 0, families[0]):families[0] + 40]


def test_palette_matches_the_design_brief():
    with stubbed(gold_dir()):
        from app.components import theme as T
    assert (T.FOREST, T.EMERALD, T.MINT, T.SAGE, T.PAPER, T.INK, T.MUTED) == (
        "#123B32", "#14745E", "#70BFA5", "#E5EEE8", "#F5F7F4", "#172B25", "#718078")


# ---- component escaping --------------------------------------------------------------------------------------------
def test_components_escape_dynamic_text():
    with stubbed(gold_dir()) as st:
        from app.components import ui
        ui.kpi_card("<img src=x>", "<b>1</b>", "<u>", "<script>alert(1)</script>", "<i>")
        ui.notice("info", "<h1>t</h1>", "<b>b</b>", ["<s>x</s>"])
        ui.page_header("<t>", "<s>", [("<k>", "<v>")])
        html_out = " ".join(st.texts("markdown"))
    assert "<script>" not in html_out and "<img" not in html_out and "<h1>t" not in html_out and "<b>1</b>" not in html_out
    assert "&lt;script&gt;" in html_out and "&lt;img src=x&gt;" in html_out


def test_unknown_data_class_gets_the_unknown_badge():
    with stubbed(gold_dir()):
        from app.components import ui
        assert "Unknown provenance" in ui.badge("not-a-class") and "Synthetic" in ui.badge("simulated")


# ---- provenance ------------------------------------------------------------------------------------------------------
def _manifest(cls="simulated"):
    return {"datasets": {"energy_readings": {"data_source_class": cls, "rows": 5, "description": "x"}}}


def test_manifest_is_found_next_to_the_gold_tables(tmp_path):
    gold = tmp_path / "processed" / "gold"
    gold.mkdir(parents=True)
    (gold / dd.PROVENANCE_FILE).write_text(json.dumps(_manifest()), encoding="utf-8")
    look = dd.locate_provenance(gold, {"engine": "spark"})
    assert look.manifest and look.path == "processed/gold/data_provenance.json" and look.issue is None


def test_catalog_alone_is_never_treated_as_a_manifest_and_no_run_means_no_guessing(tmp_path):
    gold = tmp_path / "processed" / "gold"
    gold.mkdir(parents=True)
    (gold / "_catalog.json").write_text(json.dumps({"engine": "spark", "exported_from": "hdfs", "files": 3}), encoding="utf-8")
    (tmp_path / "synthetic" / "somerun").mkdir(parents=True)
    (tmp_path / "synthetic" / "somerun" / dd.PROVENANCE_FILE).write_text(json.dumps(_manifest()), encoding="utf-8")
    look = dd.locate_provenance(gold, json.loads((gold / "_catalog.json").read_text()))
    assert look.manifest is None and look.issue is None                         # nothing fabricated, nothing silently guessed
    assert not any("somerun" in s for s in look.searched) and look.searched


def test_run_named_by_the_catalog_is_searched_and_invalid_manifests_are_reported(tmp_path):
    gold = tmp_path / "processed" / "gold"
    gold.mkdir(parents=True)
    raw = tmp_path / "raw" / "r1"
    raw.mkdir(parents=True)
    (raw / dd.PROVENANCE_FILE).write_text(json.dumps(_manifest("guess")), encoding="utf-8")
    look = dd.locate_provenance(gold, {"run": "r1"})
    assert look.manifest is None and "valid data_source_class" in look.issue and "raw/r1/data_provenance.json" in look.searched
    (raw / dd.PROVENANCE_FILE).write_text("{not json", encoding="utf-8")
    assert dd.locate_provenance(gold, {"run": "r1"}).manifest is None
    (raw / dd.PROVENANCE_FILE).write_text(json.dumps(_manifest()), encoding="utf-8")
    assert dd.locate_provenance(gold, {"run": "r1"}).manifest


def test_provenance_status_separates_known_from_unknown():
    d = pipeline_data()
    st_ok = dd.provenance_status(d)
    assert st_ok["manifest_found"] and set(st_ok["classes"].values()) <= {"simulated", "estimated"}
    bare = dataclasses.replace(d, provenance=None, provenance_lookup=dd.ProvenanceLookup(None, None, ("a/b",), None))
    s = dd.provenance_status(bare)
    assert not s["manifest_found"] and s["classes"] == {} and s["searched"] == ["a/b"]


def test_home_shows_manifest_not_found_notice_instead_of_hiding_it():
    import app.services.dashboard_data as svc
    d = pipeline_data()
    bare = dataclasses.replace(d, provenance=None, provenance_lookup=svc.ProvenanceLookup(None, None, ("processed/gold/data_provenance.json",), None))
    with stubbed(gold_dir()) as st:
        st.cache_data = lambda *a, **k: (lambda fn: fn)
        from app.components import state
        state.get_data = lambda: bare
        run_entry()
        text = " ".join(st.texts("markdown"))
    assert "Provenance manifest not found" in text and "not a provenance manifest" in text and "Unavailable" in text


# ---- record counts ----------------------------------------------------------------------------------------------------
def test_gold_hours_reconcile_with_silver_output_and_funnel_adds_up():
    d = pipeline_data()
    rc = dd.record_counts(d, d.tables["gold_daily_facility"])
    funnel = dd.pipeline_funnel(d)
    assert funnel["unaccounted"] == 0
    assert rc["reconciled"] is True and rc["gold_hours_total"] == rc["silver_rows_out"] == funnel["rows_out"] == rc["selection_hours"]


def test_record_counts_flag_a_mismatch_and_missing_report_instead_of_picking_a_number():
    d = pipeline_data()
    bad = dataclasses.replace(d, dq_report={"cleaning": {**d.dq_report["cleaning"], "rows_out": d.dq_report["cleaning"]["rows_out"] + 42}})
    rc = dd.record_counts(bad, d.tables["gold_daily_facility"])
    assert rc["reconciled"] is False and rc["difference"] == -42
    none = dd.record_counts(dataclasses.replace(d, dq_report=None), d.tables["gold_daily_facility"])
    assert none["reconciled"] is None and none["silver_rows_out"] is None and dd.pipeline_funnel(dataclasses.replace(d, dq_report=None)) is None
    inconsistent = dataclasses.replace(d, dq_report={"cleaning": {"rows_in": 100, "duplicates_removed": 5, "rows_rejected": 3, "rows_out": 90}})
    assert dd.pipeline_funnel(inconsistent)["unaccounted"] == 2


def test_selection_hours_follow_the_filters():
    d = pipeline_data()
    daily = d.tables["gold_daily_facility"]
    f = dd.default_filters(d.tables)
    narrow = dd.filter_daily(daily, dd.Filters(f.cities, f.facilities[:1], date(2023, 3, 1), date(2023, 3, 10)))
    assert dd.record_counts(d, narrow)["selection_hours"] == int(narrow["hours"].sum()) < dd.record_counts(d, daily)["selection_hours"]
    assert dd.record_counts(d, daily.iloc[0:0])["selection_hours"] == 0


# ---- filters and comparisons -----------------------------------------------------------------------------------------------
def test_cooling_filter_narrows_facilities_and_rows():
    d = pipeline_data()
    t, daily = d.tables, d.tables["gold_daily_facility"]
    f = dd.default_filters(t)
    kinds = dd.cooling_options(t)
    one = kinds[0]
    fac = dd.facility_options(t, f.cities, [one])
    assert fac and set(t["dim_facilities"].set_index("facility_id").loc[fac, "cooling_type"]) == {one}
    sub = dd.filter_daily(daily, dd.Filters(f.cities, f.facilities, f.start, f.end, (one,)))
    assert set(sub["cooling_type"]) == {one} and len(sub) < len(daily)
    assert dd.filter_daily(daily, dd.Filters(f.cities, f.facilities, f.start, f.end, ())).empty


def test_previous_period_is_equal_length_and_never_extrapolated():
    d = pipeline_data()
    daily = d.tables["gold_daily_facility"]
    f = dd.default_filters(d.tables)
    assert dd.previous_period(daily, f) is None                                # selection starts at the first day: no earlier window
    sel = dd.Filters(f.cities, f.facilities, date(2023, 6, 1), date(2023, 6, 30))
    prev = dd.previous_period(daily, sel)
    assert prev["date"].min() >= pd.Timestamp("2023-05-02") and prev["date"].max() <= pd.Timestamp("2023-05-31")
    assert prev["date"].nunique() == 30
    assert dd.pct_change(110, 100) == pytest.approx(10) and dd.pct_change(1, 0) is None and dd.pct_change(float("nan"), 1) is None


def test_peak_helpers_and_anomaly_aggregates():
    d = pipeline_data()
    daily = d.tables["gold_daily_facility"]
    pk = dd.peak_days(daily, 3)
    assert len(pk) == 3 and pk["total_kwh"].is_monotonic_decreasing and pk.iloc[0]["total_kwh"] == dd.daily_series(daily)["total_kwh"].max()
    assert dd.peak_days(daily.iloc[0:0]).empty and dd.peak_hours(pd.DataFrame()).empty
    f = dd.default_filters(d.tables)
    an = dd.filter_anomalies(d.tables["gold_anomalies"], f)
    assert dd.anomaly_monthly_counts(an)["events"].sum() == len(an) == dd.anomaly_by_facility(an)["events"].sum()
    assert dd.anomaly_monthly_counts(an.iloc[0:0]).empty


# ---- pages with the new sidebar ------------------------------------------------------------------------------------------
def test_sidebar_publishes_filters_with_cooling_unfiltered_by_default_and_reset_clears_state():
    with stubbed(gold_dir()) as st:
        run_entry()
        assert st.session_state["gc_filters"].cooling_types is None
        st.session_state["gc_cities"] = ["Mumbai"]
        st.session_state["unrelated"] = 1
        from app.components import state
        state.reset_filters()
        assert "gc_cities" not in st.session_state and st.session_state["unrelated"] == 1


def test_overview_shows_kpis_record_counts_and_synthetic_labels():
    with stubbed(gold_dir()) as st:
        run_entry()
        text = " ".join(st.texts("markdown"))
        assert st.count("error") == 0
    for needle in ("Total energy", "Average PUE", "Water consumption", "Net carbon emissions", "Renewable share", "Facilities analysed",
                   "Hourly readings in selection", "Gold vs Silver", "Synthetic"):
        assert needle in text, needle


def test_pages_work_with_a_cooling_filtered_selection():
    with stubbed(gold_dir()) as st:
        run_entry()
        f = st.session_state["gc_filters"]
        fac = dd.facility_options(st.session_state["gc_data"].tables, f.cities, [dd.cooling_options(st.session_state["gc_data"].tables)[0]])
        st.session_state["gc_filters"] = dd.Filters(f.cities, tuple(fac), f.start, f.end, (dd.cooling_options(st.session_state["gc_data"].tables)[0],))
        for page in ("regional", "energy", "water", "carbon", "anomalies", "scenarios"):
            run_page(page)
        assert st.count("error") == 0

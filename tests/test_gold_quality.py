import unittest

import pandas as pd

from utils.gold import (
    GOLD_FRESHNESS_SOURCES,
    build_gold_dq_results,
    build_pipeline_freshness,
    last_successful_ingestion,
)


def source_frames(now):
    return {
        "teams": pd.DataFrame(
            {"ingested_at_utc": [now - pd.Timedelta(hours=15)]}
        ),
        "matches": pd.DataFrame(
            {"ingested_at_utc": [now - pd.Timedelta(hours=1)]}
        ),
        "standings": pd.DataFrame(
            {"last_seen_utc": [now - pd.Timedelta(hours=1)]}
        ),
        "scorers": pd.DataFrame(
            {"last_seen_utc": [now - pd.Timedelta(hours=27)]}
        ),
    }


class GoldQualityTests(unittest.TestCase):
    def test_freshness_thresholds_emit_warn_and_fail(self):
        now = pd.Timestamp("2026-12-10T12:00:00Z")
        results = build_gold_dq_results(
            {},
            source_frames(now),
            "run-1",
            checked_at_utc=now,
            volume_expectations={},
        ).set_index("check_name")

        self.assertEqual(results.loc["freshness_warn:teams", "status"], "WARN")
        self.assertEqual(results.loc["freshness_fail:teams", "status"], "OK")
        self.assertEqual(results.loc["freshness_warn:scorers", "status"], "WARN")
        self.assertEqual(results.loc["freshness_fail:scorers", "status"], "FAIL")

    def test_recent_ingestion_without_changes_keeps_entities_fresh(self):
        now = pd.Timestamp("2026-12-18T12:00:00Z")
        frames = source_frames(now)
        old = now - pd.Timedelta(hours=72)
        frames["teams"]["ingested_at_utc"] = old
        frames["matches"]["ingested_at_utc"] = old
        frames["scorers"]["last_seen_utc"] = old

        def statuses(hours_since_ingestion):
            return build_gold_dq_results(
                {}, frames, "run", checked_at_utc=now,
                last_ingestion_utc=now - pd.Timedelta(hours=hours_since_ingestion),
            ).set_index("check_name")["status"]

        recent, stopped = statuses(1), statuses(30)
        for source_name in ("teams", "matches"):
            self.assertEqual(recent[f"freshness_fail:{source_name}"], "OK")
            self.assertEqual(stopped[f"freshness_fail:{source_name}"], "FAIL")
        self.assertEqual(recent["freshness_fail:scorers"], "FAIL")

    def test_last_successful_ingestion_respects_status_and_scope(self):
        runs = pd.DataFrame(
            [
                ("success", "2026", '["CL", "PL"]', "2026-12-16T10:00:00+00:00"),
                ("success", "2026", '["CL", "PL"]', "2026-12-16T22:00:00+00:00"),
                ("failed", "2026", '["CL", "PL"]', "2026-12-17T10:00:00+00:00"),
                ("success", "2025", '["CL", "PL"]', "2026-12-17T10:00:00+00:00"),
                ("success", "2026", '["PL"]', "2026-12-17T10:00:00+00:00"),
            ],
            columns=["status", "season", "competitions_json", "completed_at_utc"],
        )

        self.assertEqual(
            last_successful_ingestion(runs, ["PL", "CL"], 2026),
            pd.Timestamp("2026-12-16T22:00:00Z"),
        )
        self.assertIsNone(last_successful_ingestion(runs.iloc[:0], ["PL", "CL"], 2026))

    def test_reconciliation_mismatch_fails_only_when_consecutive(self):
        now = pd.Timestamp("2026-12-10T12:00:00Z")
        reconciliation = pd.DataFrame(
            [
                {
                    "competition_code": "CL",
                    "season": 2026,
                    "team_id": 57,
                    "status": "MISMATCH",
                    "played_diff": 0,
                    "points_diff": 1,
                    "goals_for_diff": 0,
                    "goals_against_diff": 0,
                }
            ]
        )
        first = build_gold_dq_results(
            {"standings_reconciliation": reconciliation},
            source_frames(now),
            "run-1",
            checked_at_utc=now,
            volume_expectations={},
        )
        check_name = "standings_mismatch:CL:2026:57"
        first_check = first.loc[first["check_name"].eq(check_name)].iloc[0]
        self.assertEqual(first_check["status"], "WARN")

        second = build_gold_dq_results(
            {"standings_reconciliation": reconciliation},
            source_frames(now),
            "run-2",
            previous_results=first,
            checked_at_utc=now + pd.Timedelta(hours=12),
            volume_expectations={},
        )
        second_check = second.loc[second["check_name"].eq(check_name)].iloc[0]
        self.assertEqual(second_check["status"], "FAIL")

        recovered = reconciliation.copy()
        recovered["status"] = "OK"
        third = build_gold_dq_results(
            {"standings_reconciliation": recovered},
            source_frames(now),
            "run-3",
            previous_results=pd.concat([first, second], ignore_index=True),
            checked_at_utc=now + pd.Timedelta(hours=24),
            volume_expectations={},
        )
        recovered_check = third.loc[third["check_name"].eq(check_name)].iloc[0]
        self.assertEqual(recovered_check["status"], "OK")

    def test_volume_severity_can_be_configured_to_fail(self):
        now = pd.Timestamp("2026-12-10T12:00:00Z")
        tables = {
            "bridge_team_competition": pd.DataFrame(
                {"competition_code": ["PL"], "team_id": [1]}
            ),
            "fact_matches": pd.DataFrame(
                {"competition_code": ["PL"], "phase_scope": ["LEAGUE"]}
            ),
        }
        results = build_gold_dq_results(
            tables,
            source_frames(now),
            "run-1",
            checked_at_utc=now,
            volume_check_severity="FAIL",
        )
        volume = results.loc[results["check_name"].eq("volume:PL")].iloc[0]

        self.assertEqual(volume["severity"], "FAIL")
        self.assertEqual(volume["status"], "FAIL")

    def test_pipeline_freshness_preserves_last_success_on_failed_run(self):
        now = pd.Timestamp("2026-12-10T12:00:00Z")
        previous = pd.DataFrame(
            [
                {
                    "dataset": "dim_teams",
                    "last_successful_run_utc": "2026-12-09T12:00:00Z",
                }
            ]
        )
        metadata = {
            dataset: {"row_count": 3, "delta_version": 4}
            for dataset in GOLD_FRESHNESS_SOURCES
        }
        result = build_pipeline_freshness(
            source_frames(now),
            metadata,
            "run-2",
            previous_freshness=previous,
            run_succeeded=False,
            checked_at_utc=now,
        ).set_index("dataset")

        self.assertEqual(
            result.loc["dim_teams", "last_successful_run_utc"],
            pd.Timestamp("2026-12-09T12:00:00Z"),
        )
        self.assertEqual(result.loc["dim_teams", "delta_version"], 4)


if __name__ == "__main__":
    unittest.main()

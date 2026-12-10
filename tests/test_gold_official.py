import tempfile
import unittest
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable, write_deltalake

from utils.gold import (
    STANDINGS_SNAPSHOT_KEYS,
    build_gold_official_tables,
    build_standings_reconciliation,
    merge_gold_snapshot_table,
)
from utils.silver import dataframe_to_arrow


def silver_standings(snapshot_id, first_seen, team10_points=4):
    rows = []
    teams = [
        (10, 1, 1, 1, 0, 4, 3, 1, 2),
        (20, 2, 0, 1, 1, 1, 1, 3, -2),
    ]
    for team_id, position, won, draw, lost, points, gf, ga, gd in teams:
        if team_id == 10:
            points = team10_points
        rows.append(
            {
                "competition_code": "CL",
                "season": 2026,
                "snapshot_id": snapshot_id,
                "standing_type": "TOTAL",
                "stage": "LEAGUE_STAGE",
                "group_name": None,
                "group_key": "NA",
                "team_id": team_id,
                "position": position,
                "played": 2,
                "won": won,
                "draw": draw,
                "lost": lost,
                "points": points,
                "goals_for": gf,
                "goals_against": ga,
                "goal_difference": gd,
                "form": "W,D",
                "source_matchday": 2,
                "first_seen_utc": first_seen,
                "last_seen_utc": first_seen,
                "content_sha256": f"content-{snapshot_id}",
            }
        )
    return rows


def silver_scorers(snapshot_id, first_seen, invalid_penalty=False):
    return [
        {
            "competition_code": "CL",
            "season": 2026,
            "snapshot_id": snapshot_id,
            "rank_in_source": 1,
            "player_id": 101,
            "player_name": "Player One",
            "nationality": "Argentina",
            "position": "Forward",
            "team_id": 10,
            "played_matches": 3,
            "goals": 4,
            "assists": 1,
            "penalties": 5 if invalid_penalty else 1,
            "limit_requested": 20,
            "first_seen_utc": first_seen,
            "last_seen_utc": first_seen,
            "content_sha256": f"scorers-{snapshot_id}",
        },
        {
            "competition_code": "CL",
            "season": 2026,
            "snapshot_id": snapshot_id,
            "rank_in_source": 2,
            "player_id": 102,
            "player_name": "Player Two",
            "nationality": "England",
            "position": "Midfielder",
            "team_id": 20,
            "played_matches": 2,
            "goals": 2,
            "assists": 0,
            "penalties": None,
            "limit_requested": 20,
            "first_seen_utc": first_seen,
            "last_seen_utc": first_seen,
            "content_sha256": f"scorers-{snapshot_id}",
        },
    ]


class GoldOfficialTests(unittest.TestCase):
    def setUp(self):
        self.old_time = "2026-12-10T00:00:00Z"
        self.new_time = "2026-12-10T12:00:00Z"
        self.standings_source = pd.DataFrame(
            silver_standings("old-standing", self.old_time)
            + silver_standings("new-standing", self.new_time)
        )
        self.scorers_source = pd.DataFrame(
            silver_scorers("old-scorers", self.old_time)
            + silver_scorers("new-scorers", self.new_time)
        )

    def build(self, standings_source=None, scorers_source=None, as_of=None):
        return build_gold_official_tables(
            self.standings_source if standings_source is None else standings_source,
            self.scorers_source if scorers_source is None else scorers_source,
            ["CL"],
            2026,
            gold_loaded_at="2026-12-11T00:00:00Z",
            as_of=as_of,
        )

    def test_latest_tables_select_newest_snapshot_and_support_as_of(self):
        latest = self.build()
        as_of = self.build(as_of="2026-12-10T06:00:00Z")

        self.assertEqual(
            set(latest["standings_official_latest"]["snapshot_id"]),
            {"new-standing"},
        )
        self.assertEqual(
            set(as_of["standings_official_latest"]["snapshot_id"]),
            {"old-standing"},
        )
        self.assertEqual(
            set(latest["top_scorers_latest"]["snapshot_id"]),
            {"new-scorers"},
        )
        self.assertEqual(
            set(latest["standings_official_snapshots"]["source"]),
            {"official"},
        )
        self.assertIn("gold_loaded_at", latest["top_scorers_latest"].columns)
        with tempfile.TemporaryDirectory() as temp_dir:
            for table_name in (
                "standings_official_latest",
                "top_scorers_latest",
            ):
                path = str(Path(temp_dir) / table_name)
                write_deltalake(
                    path, dataframe_to_arrow(latest[table_name])
                )
                stored = DeltaTable(path).to_pandas(engine="datafusion")
                self.assertEqual(len(stored), len(latest[table_name]))

    def test_invalid_standings_arithmetic_and_scorer_penalties_fail(self):
        invalid_standings = pd.DataFrame(
            silver_standings("bad-standing", self.old_time, team10_points=5)
        )
        with self.assertRaisesRegex(ValueError, "points no coincide"):
            self.build(standings_source=invalid_standings)

        invalid_scorers = pd.DataFrame(
            silver_scorers("bad-scorers", self.old_time, invalid_penalty=True)
        )
        with self.assertRaisesRegex(ValueError, "goals menor que penalties"):
            self.build(scorers_source=invalid_scorers)

        increasing_scorers = pd.DataFrame(
            silver_scorers("increasing-scorers", self.old_time)
        )
        increasing_scorers.loc[1, "goals"] = 5
        with self.assertRaisesRegex(ValueError, "Goles crecientes"):
            self.build(scorers_source=increasing_scorers)

    def test_non_contiguous_positions_and_unmapped_stages_fail(self):
        invalid_positions = pd.DataFrame(
            silver_standings("bad-position", self.old_time)
        )
        invalid_positions.loc[0, "position"] = 3
        with self.assertRaisesRegex(ValueError, "Posiciones no contiguas"):
            self.build(standings_source=invalid_positions)

        invalid_stage = pd.DataFrame(
            silver_standings("bad-stage", self.old_time)
        )
        invalid_stage.loc[:, "stage"] = "UNMAPPED_STAGE"
        with self.assertRaisesRegex(ValueError, "stages de standings sin mapear"):
            self.build(standings_source=invalid_stage)

    def test_standings_snapshot_merge_updates_seen_without_rewriting_history(self):
        tables = self.build()
        snapshots = tables["standings_official_snapshots"]
        first = snapshots.loc[
            snapshots["snapshot_id"].eq("old-standing")
        ].copy()
        later = first.copy()
        later["last_seen_utc"] = pd.Timestamp("2026-12-11T00:00:00Z")
        later["gold_loaded_at"] = pd.Timestamp("2026-12-11T00:00:00Z")

        with tempfile.TemporaryDirectory() as temp_dir:
            path = str(Path(temp_dir) / "standings_official_snapshots")
            merge_gold_snapshot_table(path, first, STANDINGS_SNAPSHOT_KEYS)
            merge_gold_snapshot_table(path, later, STANDINGS_SNAPSHOT_KEYS)
            stored = DeltaTable(path).to_pandas(engine="datafusion")

        self.assertEqual(len(stored), len(first))
        self.assertTrue(
            (
                stored["first_seen_utc"]
                == pd.Timestamp(self.old_time)
            ).all()
        )
        self.assertTrue(
            (
                stored["last_seen_utc"]
                == pd.Timestamp("2026-12-11T00:00:00Z")
            ).all()
        )

    def test_reconciliation_reports_ok_mismatch_and_stale(self):
        official = self.build()["standings_official_latest"]
        stats = pd.DataFrame(
            [
                {
                    "competition_code": "CL",
                    "season": 2026,
                    "team_id": 10,
                    "phase_scope": "LEAGUE",
                    "venue_scope": "TOTAL",
                    "played": 2,
                    "points": 4,
                    "goals_for": 3,
                    "goals_against": 1,
                },
                {
                    "competition_code": "CL",
                    "season": 2026,
                    "team_id": 20,
                    "phase_scope": "LEAGUE",
                    "venue_scope": "TOTAL",
                    "played": 2,
                    "points": 1,
                    "goals_for": 1,
                    "goals_against": 3,
                },
            ]
        )
        facts = pd.DataFrame(
            [
                {
                    "competition_code": "CL",
                    "season": 2026,
                    "phase_scope": "LEAGUE",
                    "status": "FINISHED",
                    "source_last_updated": "2026-12-10T10:00:00Z",
                }
            ]
        )
        current = build_standings_reconciliation(
            stats, official, facts, gold_loaded_at="2026-12-11T00:00:00Z"
        )
        self.assertEqual(set(current["status"]), {"OK"})
        with tempfile.TemporaryDirectory() as temp_dir:
            path = str(Path(temp_dir) / "standings_reconciliation")
            write_deltalake(path, dataframe_to_arrow(current))
            stored = DeltaTable(path).to_pandas(engine="datafusion")
        self.assertEqual(set(stored["status"]), {"OK"})

        future_facts = facts.copy()
        future_facts["status"] = "SCHEDULED"
        future_facts["source_last_updated"] = "2026-12-11T00:00:00Z"
        future_only = build_standings_reconciliation(
            stats, official, future_facts
        )
        self.assertEqual(set(future_only["status"]), {"OK"})

        mismatch_official = official.copy()
        mismatch_official.loc[
            mismatch_official["team_id"] == 10, "points"
        ] = 5
        mismatch = build_standings_reconciliation(
            stats, mismatch_official, facts
        )
        self.assertEqual(
            mismatch.loc[mismatch["team_id"] == 10, "status"].iloc[0],
            "MISMATCH",
        )

        stale_official = official.copy()
        stale_official["first_seen_utc"] = pd.Timestamp(
            "2026-12-10T08:00:00Z"
        )
        stale = build_standings_reconciliation(stats, stale_official, facts)
        self.assertEqual(set(stale["status"]), {"STALE"})


if __name__ == "__main__":
    unittest.main()

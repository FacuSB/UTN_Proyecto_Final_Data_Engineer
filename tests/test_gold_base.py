import unittest
import tempfile
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable, write_deltalake

from utils.gold import (
    build_team_season_stats_calc,
    build_gold_base,
    load_gold_checkpoints,
    merge_gold_table,
    save_gold_checkpoint,
    validate_team_season_stats_calc,
)
from utils.silver import MATCH_COLUMNS, TEAM_COLUMNS, dataframe_to_arrow


def team_row(competition_code, team_id, name, last_updated):
    row = {column: None for column in TEAM_COLUMNS}
    row.update(
        {
            "competition_code": competition_code,
            "season": 2026,
            "team_id": team_id,
            "name": name,
            "short_name": name,
            "tla": name[:3].upper(),
            "founded": 1900,
            "venue": f"{name} Stadium",
            "crest": f"https://example.test/{team_id}.svg",
            "area_id": 2072,
            "area_code": "ENG",
            "area_name": "England",
            "coach_id": 500 + team_id,
            "coach_name": f"Coach {team_id}",
            "coach_date_of_birth": pd.Timestamp("1980-01-01").date(),
            "last_updated": last_updated,
            "ingested_at_utc": "2026-12-10T00:00:00Z",
            "payload_sha256": f"hash-{competition_code}-{team_id}",
        }
    )
    return row


def match_row(
    competition_code,
    match_id,
    stage,
    home_team_id,
    away_team_id,
    status,
    full_time_home=None,
    full_time_away=None,
    winner=None,
):
    row = {column: None for column in MATCH_COLUMNS}
    row.update(
        {
            "competition_code": competition_code,
            "season": 2026,
            "match_id": match_id,
            "utc_date": "2026-12-10T20:00:00Z",
            "status": status,
            "matchday": 1,
            "stage": stage,
            "area_id": 2072,
            "area_code": "ENG",
            "area_name": "England",
            "competition_id": 2001 if competition_code == "CL" else 2021,
            "competition_name": (
                "UEFA Champions League"
                if competition_code == "CL"
                else "Premier League"
            ),
            "competition_type": "CUP" if competition_code == "CL" else "LEAGUE",
            "season_id": 2026,
            "season_start_date": pd.Timestamp("2026-08-01").date(),
            "season_end_date": pd.Timestamp("2027-05-31").date(),
            "home_team_id": home_team_id,
            "home_team_name": f"Team {home_team_id}",
            "away_team_id": away_team_id,
            "away_team_name": f"Team {away_team_id}",
            "score_winner": winner,
            "score_duration": "REGULAR" if status == "FINISHED" else None,
            "score_full_time_home": full_time_home,
            "score_full_time_away": full_time_away,
            "last_updated": "2026-12-10T22:00:00Z",
            "ingested_at_utc": "2026-12-10T22:01:00Z",
            "payload_sha256": f"match-hash-{match_id}",
        }
    )
    return row


class GoldBaseTests(unittest.TestCase):
    def setUp(self):
        self.teams = pd.DataFrame(
            [
                team_row("CL", 1, "Older shared team", "2026-11-01T00:00:00Z"),
                team_row("CL", 2, "CL team", "2026-11-02T00:00:00Z"),
                team_row("PL", 1, "Latest shared team", "2026-12-01T00:00:00Z"),
                team_row("PL", 3, "PL team", "2026-11-03T00:00:00Z"),
            ]
        )
        self.matches = pd.DataFrame(
            [
                match_row(
                    "CL", 8001, "LEAGUE_STAGE", 1, 2, "FINISHED", 1, 1, "DRAW"
                ),
                match_row(
                    "PL", 9001, "REGULAR_SEASON", 1, 3, "SCHEDULED"
                ),
            ]
        )

    def build(self, matches=None):
        return build_gold_base(
            self.teams,
            self.matches if matches is None else matches,
            ["CL", "PL"],
            2026,
            gold_loaded_at="2026-12-10T23:00:00Z",
        )

    def test_builds_global_team_dimension_and_competition_bridge(self):
        tables = self.build()
        dim_teams = tables["dim_teams"].set_index("team_id")

        self.assertEqual(len(dim_teams), 3)
        self.assertEqual(dim_teams.loc[1, "name"], "Latest shared team")
        self.assertEqual(len(tables["bridge_team_competition"]), 4)
        self.assertEqual(
            set(tables["dim_competitions"]["format"]),
            {"LEAGUE_PHASE_36", "REGULAR_SEASON"},
        )

    def test_builds_fact_result_and_finished_flag(self):
        fact_matches = self.build()["fact_matches"].set_index("match_id")

        self.assertEqual(fact_matches.loc[8001, "phase_scope"], "LEAGUE")
        self.assertEqual(fact_matches.loc[8001, "result_1x2"], "DRAW")
        self.assertTrue(fact_matches.loc[8001, "is_finished"])
        self.assertFalse(fact_matches.loc[9001, "is_finished"])
        self.assertTrue(pd.isna(fact_matches.loc[9001, "result_1x2"]))
        self.assertIn("payload_sha256", fact_matches.columns)

    def test_unmapped_stage_fails_before_gold_is_built(self):
        matches = self.matches.copy()
        matches.loc[0, "stage"] = "UNKNOWN_STAGE"

        with self.assertRaisesRegex(ValueError, "sin mapear"):
            self.build(matches)

    def test_finished_league_winner_must_match_full_time_score(self):
        matches = self.matches.copy()
        matches.loc[0, "score_winner"] = "HOME_TEAM"

        with self.assertRaisesRegex(ValueError, "score_winner incoherente"):
            self.build(matches)

    def test_calculated_league_stats_include_form_venues_and_remaining_fixtures(self):
        matches = self.matches.copy()
        matches.loc[0, "utc_date"] = "2026-11-01T20:00:00Z"
        second_match = match_row(
            "CL", 8002, "LEAGUE_STAGE", 2, 1, "FINISHED", 0, 2, "AWAY_TEAM"
        )
        second_match["utc_date"] = "2026-11-10T20:00:00Z"
        future_match = match_row(
            "CL", 8003, "LEAGUE_STAGE", 1, 2, "SCHEDULED"
        )
        future_match["utc_date"] = "2026-12-20T20:00:00Z"
        matches = pd.concat(
            [matches, pd.DataFrame([second_match, future_match])],
            ignore_index=True,
        )
        fact_matches = self.build(matches)["fact_matches"]

        stats = build_team_season_stats_calc(
            fact_matches,
            computed_at="2026-12-21T00:00:00Z",
            gold_loaded_at="2026-12-21T00:00:00Z",
        )
        team_stats = stats.loc[
            (stats["competition_code"] == "CL")
            & (stats["team_id"] == 1)
            & (stats["venue_scope"] == "TOTAL")
        ].iloc[0]
        home_stats = stats.loc[
            (stats["competition_code"] == "CL")
            & (stats["team_id"] == 1)
            & (stats["venue_scope"] == "HOME")
        ].iloc[0]
        away_stats = stats.loc[
            (stats["competition_code"] == "CL")
            & (stats["team_id"] == 1)
            & (stats["venue_scope"] == "AWAY")
        ].iloc[0]

        self.assertEqual(int(team_stats["played"]), 2)
        self.assertEqual(int(team_stats["won"]), 1)
        self.assertEqual(int(team_stats["drawn"]), 1)
        self.assertEqual(int(team_stats["goals_for"]), 3)
        self.assertEqual(int(team_stats["goals_against"]), 1)
        self.assertEqual(int(team_stats["points"]), 4)
        self.assertEqual(team_stats["form_last5"], "DW")
        self.assertEqual(int(team_stats["matches_remaining"]), 1)
        self.assertFalse(team_stats["is_complete"])
        self.assertEqual(int(home_stats["drawn"]), 1)
        self.assertEqual(int(home_stats["matches_remaining"]), 1)
        self.assertEqual(int(away_stats["won"]), 1)
        self.assertEqual(int(away_stats["matches_remaining"]), 0)
        self.assertTrue(away_stats["is_complete"])
        self.assertTrue(validate_team_season_stats_calc(stats))

    def test_cancelled_fixtures_do_not_count_as_remaining(self):
        facts = self.build()["fact_matches"]
        facts.loc[facts["match_id"] == 9001, "status"] = "CANCELLED"
        stats = build_team_season_stats_calc(facts)
        team_stats = stats.loc[
            (stats["competition_code"] == "PL")
            & (stats["team_id"] == 1)
            & (stats["venue_scope"] == "TOTAL")
        ].iloc[0]

        self.assertEqual(int(team_stats["matches_remaining"]), 0)
        self.assertTrue(team_stats["is_complete"])

    def test_form_keeps_only_the_last_five_results_oldest_first(self):
        template = self.build()["fact_matches"].iloc[0].copy()
        outcomes = [
            ("DRAW", 1, 1),
            ("HOME_TEAM", 2, 0),
            ("AWAY_TEAM", 0, 1),
            ("HOME_TEAM", 1, 0),
            ("DRAW", 0, 0),
            ("AWAY_TEAM", 0, 2),
        ]
        rows = []
        for index, (winner, home_goals, away_goals) in enumerate(outcomes):
            row = template.copy()
            row["match_id"] = 8100 + index
            row["utc_date"] = pd.Timestamp("2026-10-01T20:00:00Z") + pd.Timedelta(
                days=index
            )
            row["home_team_id"] = 1
            row["away_team_id"] = 2
            row["score_winner"] = winner
            row["score_full_time_home"] = home_goals
            row["score_full_time_away"] = away_goals
            rows.append(row)

        stats = build_team_season_stats_calc(pd.DataFrame(rows))
        team_stats = stats.loc[
            (stats["team_id"] == 1) & (stats["venue_scope"] == "TOTAL")
        ].iloc[0]

        self.assertEqual(team_stats["form_last5"], "WLWDL")

    def test_knockout_goals_and_points_remain_null_until_verified(self):
        knockout_match = self.build()["fact_matches"].iloc[0].copy()
        knockout_match["phase_scope"] = "KNOCKOUT"
        knockout_match["score_winner"] = "HOME_TEAM"
        knockout_match["score_full_time_home"] = 2
        knockout_match["score_full_time_away"] = 1
        facts = pd.DataFrame([knockout_match])

        stats = build_team_season_stats_calc(facts)
        winner = stats.loc[
            (stats["team_id"] == 1) & (stats["venue_scope"] == "TOTAL")
        ].iloc[0]

        self.assertEqual(int(winner["won"]), 1)
        self.assertTrue(pd.isna(winner["goals_for"]))
        self.assertTrue(pd.isna(winner["points"]))

    def test_calculated_stats_validation_rejects_bad_points(self):
        stats = build_team_season_stats_calc(self.build()["fact_matches"])
        stats.loc[
            (stats["competition_code"] == "CL")
            & (stats["venue_scope"] == "TOTAL"),
            "points",
        ] = 99

        with self.assertRaisesRegex(ValueError, "points no coincide"):
            validate_team_season_stats_calc(stats)

    def test_calculated_stats_round_trip_through_delta(self):
        stats = build_team_season_stats_calc(self.build()["fact_matches"])

        with tempfile.TemporaryDirectory() as temp_dir:
            path = str(Path(temp_dir) / "team_season_stats_calc")
            write_deltalake(path, dataframe_to_arrow(stats))
            stored = DeltaTable(path).to_pandas(engine="datafusion")

        self.assertEqual(len(stored), len(stats))
        self.assertEqual(
            set(stored["venue_scope"].dropna()),
            {"TOTAL", "HOME", "AWAY"},
        )
        self.assertEqual(set(stored["source"].dropna()), {"calculated"})

    def test_gold_merge_updates_and_inserts_without_deleting_old_rows(self):
        first = pd.DataFrame(
            {
                "team_id": pd.Series([1, 2], dtype="Int64"),
                "name": pd.Series(["Old One", "Keep Two"], dtype="string[pyarrow]"),
                "gold_loaded_at": pd.to_datetime(
                    ["2026-12-10T00:00:00Z"] * 2, utc=True
                ),
            }
        )
        second = pd.DataFrame(
            {
                "team_id": pd.Series([1, 3], dtype="Int64"),
                "name": pd.Series(["Updated One", "New Three"], dtype="string[pyarrow]"),
                "gold_loaded_at": pd.to_datetime(
                    ["2026-12-11T00:00:00Z"] * 2, utc=True
                ),
            }
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            path = str(Path(temp_dir) / "dim_teams")
            write_deltalake(path, dataframe_to_arrow(first))
            merge_gold_table(path, second, ["team_id"])
            stored = DeltaTable(path).to_pandas(engine="datafusion").set_index("team_id")

        self.assertEqual(len(stored), 3)
        self.assertEqual(stored.loc[1, "name"], "Updated One")
        self.assertEqual(stored.loc[2, "name"], "Keep Two")

    def test_gold_checkpoints_are_upserted_by_source(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = str(Path(temp_dir) / "gold_ingestion_state")
            save_gold_checkpoint(path, "teams", 3, "scope-v1")
            save_gold_checkpoint(path, "teams", 4, "scope-v1")
            checkpoints = load_gold_checkpoints(path)

        self.assertEqual(set(checkpoints), {"teams"})
        self.assertEqual(checkpoints["teams"]["source_version"], 4)
        self.assertEqual(checkpoints["teams"]["scope_signature"], "scope-v1")

    def test_all_gold_base_schemas_round_trip_through_delta(self):
        tables = self.build()
        merge_keys = {
            "dim_competitions": ["competition_code", "season"],
            "dim_teams": ["team_id"],
            "bridge_team_competition": ["competition_code", "season", "team_id"],
            "ref_stage_phase": ["competition_code", "stage"],
            "fact_matches": ["match_id"],
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            for table_name, frame in tables.items():
                path = str(Path(temp_dir) / table_name)
                write_deltalake(path, dataframe_to_arrow(frame))
                merge_gold_table(path, frame, merge_keys[table_name])
                stored = DeltaTable(path).to_pandas(engine="datafusion")
                self.assertEqual(len(stored), len(frame), table_name)


if __name__ == "__main__":
    unittest.main()

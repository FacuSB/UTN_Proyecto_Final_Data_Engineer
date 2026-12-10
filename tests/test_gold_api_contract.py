import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

import pandas as pd
from pydantic import BaseModel

from api import models
from api.gold_repository import GoldRepository, TABLE_COLUMNS


class FakeDeltaTable:
    frames = {}
    versions = {}
    requested_columns = []
    requested_uris = []

    def __init__(self, table_uri, storage_options=None):
        self.table_name = table_uri.rsplit("/", 1)[-1]
        self.requested_uris.append(table_uri)
        if storage_options is not None:
            self.storage_options = storage_options

    @classmethod
    def is_deltatable(cls, table_uri, storage_options=None):
        table_name = table_uri.rsplit("/", 1)[-1]
        return table_name in cls.frames

    def to_pandas(self, columns, engine):
        if columns is None:
            raise AssertionError("The repository must project columns explicitly.")
        self.requested_columns.append((self.table_name, tuple(columns)))
        return self.frames[self.table_name].loc[:, columns].copy()


def match_frame(match_id=9001):
    row = {column: None for column in TABLE_COLUMNS["fact_matches"]}
    row.update(
        {
            "competition_code": "PL",
            "season": 2026,
            "match_id": match_id,
            "utc_date": pd.Timestamp("2026-12-10T20:00:00Z"),
            "status": "SCHEDULED",
            "matchday": 1,
            "stage": "REGULAR_SEASON",
            "competition_id": 2021,
            "competition_name": "Premier League",
            "competition_type": "LEAGUE",
            "season_start_date": pd.Timestamp("2026-08-01").date(),
            "season_end_date": pd.Timestamp("2027-05-31").date(),
            "home_team_id": 1,
            "home_team_name": "Home",
            "away_team_id": 2,
            "away_team_name": "Away",
            "phase_scope": "LEAGUE",
            "is_finished": False,
            "gold_loaded_at": pd.Timestamp("2026-12-09T12:00:00Z"),
        }
    )
    return pd.DataFrame([row], columns=TABLE_COLUMNS["fact_matches"])


def standings_frame():
    rows = []
    for code, snapshot_id, first_seen, team_id in (
        ("CL", "cl-old", "2026-12-01T00:00:00Z", 10),
        ("CL", "cl-new", "2026-12-02T00:00:00Z", 10),
        ("PL", "pl-new", "2026-12-03T00:00:00Z", 20),
    ):
        row = {
            column: None
            for column in TABLE_COLUMNS["standings_official_snapshots"]
        }
        row.update(
            {
                "competition_code": code,
                "season": 2026,
                "snapshot_id": snapshot_id,
                "standing_type": "TOTAL",
                "stage": (
                    "LEAGUE_STAGE" if code == "CL" else "REGULAR_SEASON"
                ),
                "group_key": "NA",
                "team_id": team_id,
                "position": 1,
                "played": 0,
                "won": 0,
                "draw": 0,
                "lost": 0,
                "points": 0,
                "goals_for": 0,
                "goals_against": 0,
                "goal_difference": 0,
                "source": "official",
                "first_seen_utc": pd.Timestamp(first_seen),
                "last_seen_utc": pd.Timestamp(first_seen),
            }
        )
        rows.append(row)
    return pd.DataFrame(
        rows, columns=TABLE_COLUMNS["standings_official_snapshots"]
    )


def row_for(table_name, values):
    row = {column: None for column in TABLE_COLUMNS[table_name]}
    row.update(values)
    return row


def freshness_frame(fact_version=1):
    rows = []
    for table_name in TABLE_COLUMNS:
        if table_name == "pipeline_freshness":
            continue
        rows.append(
            row_for(
                "pipeline_freshness",
                {
                    "dataset": table_name,
                    "run_id": "run-1",
                    "last_successful_run_utc": "2026-12-09T12:00:00Z",
                    "source_max_ingested_at_utc": "2026-12-09T11:00:00Z",
                    "row_count": 1,
                    "delta_version": (
                        fact_version if table_name == "fact_matches" else 1
                    ),
                    "gold_loaded_at": "2026-12-09T12:00:00Z",
                },
            )
        )
    return pd.DataFrame(rows, columns=TABLE_COLUMNS["pipeline_freshness"])


class GoldApiContractTests(unittest.TestCase):
    def setUp(self):
        team = row_for(
            "dim_teams",
            {"team_id": 1, "name": "Home", "gold_loaded_at": "2026-12-09T12:00:00Z"},
        )
        competition = row_for(
            "dim_competitions",
            {
                "competition_code": "PL",
                "season": 2026,
                "competition_name": "Premier League",
                "gold_loaded_at": "2026-12-09T12:00:00Z",
            },
        )
        calculated_stats = row_for(
            "team_season_stats_calc",
            {
                "competition_code": "PL",
                "season": 2026,
                "team_id": 1,
                "phase_scope": "LEAGUE",
                "venue_scope": "TOTAL",
                "played": 0,
                "won": 0,
                "drawn": 0,
                "lost": 0,
                "is_complete": True,
                "source": "calculated",
                "computed_from_max_source_update": "2026-12-09T11:00:00Z",
                "computed_at": "2026-12-09T12:00:00Z",
            },
        )
        scorers = row_for(
            "top_scorers_snapshots",
            {
                "competition_code": "PL",
                "season": 2026,
                "snapshot_id": "pl-scorers",
                "rank_in_source": 1,
                "player_id": 100,
                "player_name": "Player One",
                "goals": 1,
                "limit_requested": 20,
                "source": "official",
                "first_seen_utc": "2026-12-09T10:00:00Z",
                "last_seen_utc": "2026-12-09T10:00:00Z",
            },
        )
        FakeDeltaTable.frames = {
            "pipeline_freshness": freshness_frame(),
            "fact_matches": match_frame(),
            "dim_teams": pd.DataFrame([team], columns=TABLE_COLUMNS["dim_teams"]),
            "bridge_team_competition": pd.DataFrame(
                [
                    {
                        "competition_code": "PL",
                        "season": 2026,
                        "team_id": 1,
                    }
                ],
                columns=TABLE_COLUMNS["bridge_team_competition"],
            ),
            "dim_competitions": pd.DataFrame(
                [competition], columns=TABLE_COLUMNS["dim_competitions"]
            ),
            "team_season_stats_calc": pd.DataFrame(
                [calculated_stats],
                columns=TABLE_COLUMNS["team_season_stats_calc"],
            ),
            "standings_official_snapshots": standings_frame(),
            "standings_official_latest": standings_frame(),
            "top_scorers_snapshots": pd.DataFrame(
                [scorers], columns=TABLE_COLUMNS["top_scorers_snapshots"]
            ),
            "top_scorers_latest": pd.DataFrame(
                [scorers], columns=TABLE_COLUMNS["top_scorers_latest"]
            ),
        }
        FakeDeltaTable.versions = {}
        FakeDeltaTable.requested_columns = []
        FakeDeltaTable.requested_uris = []
        self.repository = GoldRepository(
            bucket="football",
            root_prefix="warehouse",
            storage_options={
                "AWS_ACCESS_KEY_ID": "read-only-key",
                "AWS_SECRET_ACCESS_KEY": "read-only-secret",
            },
            default_season=2026,
        )

    def test_api_models_have_source_and_as_of_without_internal_fields(self):
        response_models = (
            models.CompetitionsResponse,
            models.TeamsResponse,
            models.TeamResponse,
            models.MatchesResponse,
            models.MatchResponse,
            models.TeamSeasonStatsResponse,
            models.StandingsResponse,
            models.ScorersResponse,
            models.FreshnessResponse,
        )
        for model_type in response_models:
            with self.subTest(model=model_type.__name__):
                self.assertIn("source", model_type.model_fields)
                self.assertIn("data_as_of", model_type.model_fields)

        model_types = [
            value
            for value in vars(models).values()
            if isinstance(value, type) and issubclass(value, BaseModel)
        ]
        forbidden_names = {
            "raw_payload",
            "raw_json",
            "ingested_at_utc",
            "access_key",
            "secret_key",
            "credentials",
        }
        for model_type in model_types:
            for field_name in model_type.model_fields:
                lowered = field_name.lower()
                self.assertNotIn(lowered, forbidden_names)
                self.assertFalse(lowered.endswith("sha256"))
                self.assertFalse(lowered.endswith("ingested_at_utc"))
                self.assertFalse(lowered.startswith("raw_"))

    def test_matches_are_projected_and_serialized_without_internal_columns(self):
        with patch("api.gold_repository.DeltaTable", FakeDeltaTable):
            response = self.repository.list_matches(competition_code="pl")

        self.assertEqual(response.source, "gold")
        self.assertEqual(response.items[0].match_id, 9001)
        self.assertEqual(response.items[0].utc_date.tzinfo, timezone.utc)
        self.assertEqual(
            set(FakeDeltaTable.requested_uris),
            {
                "s3://football/warehouse/gold/football_data/pipeline_freshness",
                "s3://football/warehouse/gold/football_data/fact_matches",
            },
        )
        requested = dict(FakeDeltaTable.requested_columns)["fact_matches"]
        self.assertNotIn("payload_sha256", requested)
        self.assertNotIn("ingested_at_utc", requested)
        serialized = response.model_dump()
        self.assertNotIn("payload_sha256", str(serialized))
        self.assertNotIn("ingested_at_utc", str(serialized))

    def test_all_planned_repository_reads_return_typed_response_models(self):
        with patch("api.gold_repository.DeltaTable", FakeDeltaTable):
            self.assertEqual(len(self.repository.list_competitions().items), 1)
            self.assertEqual(len(self.repository.list_teams().items), 1)
            self.assertEqual(self.repository.get_team(1).team.team_id, 1)
            self.assertEqual(len(self.repository.list_matches().items), 1)
            self.assertEqual(self.repository.get_match(9001).match.match_id, 9001)
            self.assertEqual(
                self.repository.get_team_stats("PL").items[0].source,
                "calculated",
            )
            self.assertEqual(
                self.repository.get_standings("PL").items[0].source,
                "official",
            )
            self.assertEqual(
                self.repository.get_scorers("PL").items[0].source,
                "official",
            )
            freshness = self.repository.get_freshness()
            fact_freshness = next(
                item for item in freshness.items
                if item.dataset == "fact_matches"
            )
            self.assertEqual(
                fact_freshness.source_data_as_of.isoformat(),
                "2026-12-09T11:00:00+00:00",
            )

    def test_as_of_uses_the_competition_snapshot_at_or_before_timestamp(self):
        with patch("api.gold_repository.DeltaTable", FakeDeltaTable):
            response = self.repository.get_standings(
                "CL", as_of=datetime(2026, 12, 2, 12, tzinfo=timezone.utc)
            )

        self.assertEqual(response.source, "official")
        self.assertEqual(response.data_as_of.isoformat(), "2026-12-02T00:00:00+00:00")
        self.assertEqual(len(response.items), 1)
        self.assertEqual(response.items[0].team_id, 10)
        self.assertEqual(response.items[0].stage, "LEAGUE_STAGE")
        self.assertNotIn("snapshot_id", response.model_dump())
        self.assertNotIn("group_key", response.model_dump())

    def test_configuration_uses_separate_read_only_credentials(self):
        contents = (
            "[minio]\n"
            "endpoint_url = http://localhost:9000\n"
            "bucket = football\n"
            "root_prefix = warehouse\n"
            "access_key = writer-key\n"
            "secret_key = writer-secret\n"
            "secure = false\n"
            "\n"
            "[pipeline]\n"
            "season = 2030\n"
            "\n"
            "[gold_api_readonly]\n"
            "access_key = reader-key\n"
            "secret_key = reader-secret\n"
        )
        with tempfile.TemporaryDirectory() as temp_dir:
            config_path = Path(temp_dir) / "config.conf"
            config_path.write_text(contents, encoding="utf-8")
            repository = GoldRepository.from_config(config_path)

        self.assertEqual(repository.default_season, 2030)
        self.assertEqual(
            repository._storage_options["AWS_ACCESS_KEY_ID"], "reader-key"
        )
        self.assertEqual(
            repository._storage_options["AWS_SECRET_ACCESS_KEY"],
            "reader-secret",
        )
        self.assertNotIn(
            "writer-secret",
            repr(repository._storage_options),
        )
        self.assertTrue(
            repository._table_uri("fact_matches").startswith(
                "s3://football/warehouse/gold/"
            )
        )
        with self.assertRaises(ValueError):
            repository._table_uri("silver/matches_current")

    def test_cache_is_invalidated_by_freshness_delta_versions(self):
        with patch("api.gold_repository.DeltaTable", FakeDeltaTable):
            first = self.repository.list_matches()
            FakeDeltaTable.frames["fact_matches"] = match_frame(match_id=9002)
            FakeDeltaTable.frames["pipeline_freshness"] = freshness_frame(
                fact_version=2
            )
            second = self.repository.list_matches()

        self.assertEqual(first.items[0].match_id, 9001)
        self.assertEqual(second.items[0].match_id, 9002)

    def test_freshness_response_is_not_stale_when_table_versions_are_unchanged(self):
        with patch("api.gold_repository.DeltaTable", FakeDeltaTable):
            first = self.repository.get_freshness()
            FakeDeltaTable.frames["pipeline_freshness"].loc[
                :, "last_successful_run_utc"
            ] = "2026-12-10T00:00:00Z"
            second = self.repository.get_freshness()

        self.assertNotEqual(
            first.items[0].last_successful_run_utc,
            second.items[0].last_successful_run_utc,
        )


if __name__ == "__main__":
    unittest.main()

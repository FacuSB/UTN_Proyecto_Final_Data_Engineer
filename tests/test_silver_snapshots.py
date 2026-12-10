import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable

from utils.silver_snapshots import (
    merge_snapshot_delta,
    next_response_watermark,
    scope_api_responses,
    transform_scorers_snapshots,
    transform_standings_snapshots,
)


def api_response(
    resource,
    payload,
    run_id="run-1",
    requested_at_utc="2026-12-10T00:00:00Z",
    params=None,
):
    return {
        "competition_code": "CL",
        "season": "2026",
        "resource": resource,
        "run_id": run_id,
        "requested_at_utc": requested_at_utc,
        "http_status": 200,
        "request_params_json": json.dumps(params or {"season": 2026}),
        "raw_payload": json.dumps(payload),
    }


def standing_entry(team_id, name, position):
    return {
        "position": position,
        "playedGames": 2,
        "won": 1,
        "draw": 1,
        "lost": 0,
        "points": 4,
        "goalsFor": 3,
        "goalsAgainst": 1,
        "goalDifference": 2,
        "form": "W,D",
        "team": {
            "id": team_id,
            "name": name,
            "shortName": name,
            "tla": name[:3].upper(),
            "crest": f"https://example.test/{team_id}.svg",
        },
    }


class SilverSnapshotsTests(unittest.TestCase):
    def test_normalizes_standings_types_and_null_group(self):
        payload = {
            "filters": {"matchday": 2},
            "standings": [
                {
                    "stage": "LEAGUE_STAGE",
                    "type": standing_type,
                    "group": None,
                    "table": [standing_entry(57, "Arsenal FC", 1)],
                }
                for standing_type in ("TOTAL", "HOME", "AWAY")
            ],
        }

        result = transform_standings_snapshots(
            pd.DataFrame([api_response("standings", payload)]), ["CL", "PL"], 2026
        )

        self.assertEqual(result["standing_type"].tolist(), ["AWAY", "HOME", "TOTAL"])
        self.assertEqual(result["stage"].tolist(), ["LEAGUE_STAGE"] * 3)
        self.assertEqual(result["group_key"].tolist(), ["NA"] * 3)
        self.assertEqual(result["source_matchday"].tolist(), [2] * 3)
        self.assertEqual(result["source"].tolist(), ["official"] * 3)

    def test_identical_standings_snapshot_updates_last_seen_only(self):
        payload = {
            "filters": {"matchday": 2},
            "standings": [
                {
                    "stage": "LEAGUE_STAGE",
                    "type": "TOTAL",
                    "group": None,
                    "table": [standing_entry(57, "Arsenal FC", 1)],
                }
            ],
        }
        source = pd.DataFrame(
            [
                api_response("standings", payload),
                api_response(
                    "standings",
                    payload,
                    run_id="run-2",
                    requested_at_utc="2026-12-10T12:00:00Z",
                ),
            ]
        )

        result = transform_standings_snapshots(source, ["CL"], 2026)

        self.assertEqual(len(result), 1)
        self.assertEqual(result.iloc[0]["run_id"], "run-1")
        self.assertEqual(
            result.iloc[0]["first_seen_utc"],
            pd.Timestamp("2026-12-10T00:00:00Z"),
        )
        self.assertEqual(
            result.iloc[0]["last_seen_utc"],
            pd.Timestamp("2026-12-10T12:00:00Z"),
        )

    def test_normalizes_scorers_in_source_order_and_keeps_optional_nulls(self):
        payload = {
            "scorers": [
                {
                    "player": {
                        "id": 101,
                        "name": "Player One",
                        "nationality": "England",
                        "position": "Forward",
                    },
                    "team": {"id": 57, "name": "Arsenal FC"},
                    "playedMatches": 3,
                    "goals": 4,
                    "assists": None,
                    "penalties": None,
                },
                {
                    "player": {"id": 102, "name": "Player Two"},
                    "team": {"id": 61, "name": "Chelsea FC"},
                    "playedMatches": 2,
                    "goals": 2,
                    "assists": 1,
                    "penalties": 0,
                },
            ]
        }

        result = transform_scorers_snapshots(
            pd.DataFrame(
                [
                    api_response(
                        "scorers", payload, params={"season": 2026, "limit": 20}
                    )
                ]
            ),
            ["CL", "PL"],
            2026,
        )

        self.assertEqual(result["player_id"].tolist(), [101, 102])
        self.assertEqual(result["rank_in_source"].tolist(), [1, 2])
        self.assertEqual(result["limit_requested"].tolist(), [20, 20])
        self.assertNotIn("raw_payload", result.columns)
        self.assertTrue(pd.isna(result.iloc[0]["assists"]))
        self.assertTrue(pd.isna(result.iloc[0]["penalties"]))

    def test_scopes_incremental_responses_and_advances_utc_watermark(self):
        source = pd.DataFrame(
            [
                api_response(
                    "standings",
                    {"standings": []},
                    requested_at_utc="2026-12-10T00:00:00Z",
                ),
                {
                    **api_response("scorers", {"scorers": []}),
                    "competition_code": "PL",
                    "requested_at_utc": "2026-12-10T12:00:00Z",
                },
            ]
        )

        scoped = scope_api_responses(source, "standings", ["CL"], 2026)
        watermark = next_response_watermark(
            scoped, previous="2026-12-09T12:00:00+00:00"
        )

        self.assertEqual(len(scoped), 1)
        self.assertEqual(watermark, "2026-12-10T00:00:00+00:00")

    def test_merge_is_idempotent_and_preserves_first_seen(self):
        payload = {
            "filters": {"matchday": 2},
            "standings": [
                {
                    "stage": "LEAGUE_STAGE",
                    "type": "TOTAL",
                    "group": None,
                    "table": [standing_entry(57, "Arsenal FC", 1)],
                }
            ],
        }
        first = transform_standings_snapshots(
            pd.DataFrame([api_response("standings", payload)]), ["CL"], 2026
        )
        second = transform_standings_snapshots(
            pd.DataFrame(
                [
                    api_response(
                        "standings",
                        payload,
                        run_id="run-2",
                        requested_at_utc="2026-12-10T12:00:00Z",
                    )
                ]
            ),
            ["CL"],
            2026,
        )

        with tempfile.TemporaryDirectory() as temp_dir:
            table_path = str(Path(temp_dir) / "standings")
            merge_keys = [
                "competition_code", "season", "snapshot_id", "standing_type",
                "stage", "group_key", "team_id",
            ]
            merge_snapshot_delta(table_path, first, merge_keys)
            merge_snapshot_delta(table_path, second, merge_keys)
            stored = DeltaTable(table_path).to_pandas(engine="datafusion")

        self.assertEqual(len(stored), 1)
        self.assertEqual(stored.iloc[0]["run_id"], "run-1")
        self.assertEqual(
            stored.iloc[0]["first_seen_utc"],
            pd.Timestamp("2026-12-10T00:00:00Z"),
        )
        self.assertEqual(
            stored.iloc[0]["last_seen_utc"],
            pd.Timestamp("2026-12-10T12:00:00Z"),
        )


if __name__ == "__main__":
    unittest.main()

import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import yaml
from fastapi.testclient import TestClient

from api import models
from api.gold_repository import (
    GoldDataUnavailableError,
    GoldEntityNotFoundError,
    GoldRepository,
    TABLE_COLUMNS,
)
from api.main import create_app, load_repository, load_token

ROOT = Path(__file__).resolve().parents[1]
ENVIRON = {
    "GOLD_API_ENDPOINT_URL": "https://cuenta.example.com/",
    "GOLD_API_BUCKET": "football",
    "GOLD_API_ROOT_PREFIX": "warehouse",
    "GOLD_API_ACCESS_KEY": "reader-key",
    "GOLD_API_SECRET_KEY": "reader-secret",
    "GOLD_API_SEASON": "2026",
}


def competition(code):
    values = dict.fromkeys(models.Competition.model_fields)
    return models.Competition(**{**values, "competition_code": code, "season": 2026})


def fake_repository():
    repository = MagicMock(spec=GoldRepository)
    gold = {"source": "gold", "data_as_of": None}
    official = {"source": "official", "data_as_of": None, "as_of": None, "items": []}
    team = dict.fromkeys(models.Team.model_fields)
    team.update(team_id=57, name="Arsenal FC", competition_codes=["PL"])
    match = dict.fromkeys(models.Match.model_fields)
    match.update(
        competition_code="PL", season=2026, match_id=1, status="TIMED",
        utc_date=datetime(2026, 12, 14, 20, tzinfo=timezone.utc),
        stage="REGULAR_SEASON", home_team_id=57, away_team_id=58,
        phase_scope="LEAGUE", is_finished=False,
    )
    repository.list_competitions.return_value = models.CompetitionsResponse(
        **gold, items=[competition("CL"), competition("PL")]
    )
    repository.list_teams.return_value = models.TeamsResponse(**gold, items=[team])
    repository.get_team.return_value = models.TeamResponse(**gold, team=team)
    repository.list_matches.return_value = models.MatchesResponse(
        **gold, items=[match]
    )
    repository.get_match.return_value = models.MatchResponse(**gold, match=match)
    repository.get_team_stats.return_value = models.TeamSeasonStatsResponse(
        source="calculated", data_as_of=None, items=[]
    )
    repository.get_standings.return_value = models.StandingsResponse(**official)
    repository.get_scorers.return_value = models.ScorersResponse(**official)
    repository.get_freshness.return_value = models.FreshnessResponse(**gold, items=[])
    return repository


class ApiHttpTests(unittest.TestCase):
    def setUp(self):
        self.repository = fake_repository()
        client = TestClient(
            create_app(self.repository), raise_server_exceptions=False
        )
        self.client = client.__enter__()
        self.addCleanup(client.__exit__, None, None, None)

    def assert_error(self, response, status, code):
        self.assertEqual(response.status_code, status, response.text)
        self.assertEqual(set(response.json()), {"error"})
        self.assertEqual(response.json()["error"]["code"], code)

    def test_every_route_returns_the_repository_response(self):
        for path in (
            "/competitions", "/teams", "/teams/57", "/matches", "/matches/1",
            "/competitions/PL/team-stats", "/competitions/pl/standings",
            "/competitions/PL/scorers", "/meta/freshness",
        ):
            with self.subTest(path=path):
                response = self.client.get(f"/v1{path}")
                self.assertEqual(response.status_code, 200, response.text)
                self.assertIn("data_as_of", response.json())
        self.assertEqual(
            self.client.get("/v1/matches/1").json()["match"]["utc_date"],
            "2026-12-14T20:00:00Z",
        )

    def test_parameters_reach_the_repository(self):
        self.client.get(
            "/v1/matches?competition_code=PL&season=2026&status=FINISHED"
            "&date_from=2026-12-14&date_to=2026-12-14T20:00:00-03:00"
        )
        self.repository.list_matches.assert_called_once_with(
            competition_code="PL",
            season=2026,
            status="FINISHED",
            date_from=datetime(2026, 12, 14, tzinfo=timezone.utc),
            date_to=datetime(2026, 12, 14, 23, tzinfo=timezone.utc),
        )
        self.client.get("/v1/competitions/PL/team-stats?is_complete=false")
        self.repository.get_team_stats.assert_called_once_with(
            "PL", season=None, is_complete=False
        )

    def test_standing_type_defaults_to_total_and_all_removes_the_filter(self):
        for query, expected in (("", "TOTAL"), ("?standing_type=ALL", None)):
            self.client.get(f"/v1/competitions/PL/standings{query}")
            self.assertEqual(
                self.repository.get_standings.call_args.kwargs["standing_type"],
                expected,
            )

    def test_missing_resources_return_404(self):
        self.repository.get_team.side_effect = GoldEntityNotFoundError("No existe.")
        self.repository.get_match.side_effect = GoldEntityNotFoundError("No existe.")
        for path in (
            "/v1/teams/9", "/v1/matches/9", "/v1/competitions/XX/team-stats",
            "/v1/competitions/XX/standings", "/v1/competitions/XX/scorers",
            "/v1/otra",
        ):
            with self.subTest(path=path):
                self.assert_error(self.client.get(path), 404, "not_found")

    def test_invalid_parameters_return_422(self):
        for path in (
            "/teams/abc", "/teams/0", f"/matches/{2**63}", "/teams?season=abc",
            "/teams?season=99999", "/teams?competition_code=%20",
            "/matches?date_from=ayer", "/matches?date_from=2026",
            "/matches?date_from=9999-12-31T23:59:59-03:00",
            "/matches?date_from=2026-12-15&date_to=2026-12-14",
            "/competitions/PL/standings?standing_type=OTRO",
            "/competitions/PL/team-stats?is_complete=quizas",
        ):
            with self.subTest(path=path):
                self.assert_error(
                    self.client.get(f"/v1{path}"), 422, "invalid_parameter"
                )

    def test_only_get_is_allowed(self):
        self.assert_error(
            self.client.post("/v1/teams"), 405, "method_not_allowed"
        )

    def test_failures_do_not_leak_details(self):
        for error, status, code in (
            (GoldDataUnavailableError("s3://secreto"), 503, "data_unavailable"),
            (ValueError("s3://secreto"), 500, "internal_error"),
        ):
            self.repository.list_teams.side_effect = error
            with self.subTest(status=status):
                with patch("api.main.logger"):
                    response = self.client.get("/v1/teams")
                self.assert_error(response, status, code)
                self.assertNotIn("secreto", response.text)

    def test_health_and_docs_do_not_read_gold(self):
        self.assertEqual(self.client.get("/health").json(), {"status": "ok"})
        self.assertEqual(self.client.get("/").url.path, "/docs")
        self.assertEqual(self.repository.method_calls, [])


class TokenTests(unittest.TestCase):
    TOKEN = "t" * 43

    def setUp(self):
        self.repository = fake_repository()
        client = TestClient(create_app(self.repository, token=self.TOKEN))
        self.client = client.__enter__()
        self.addCleanup(client.__exit__, None, None, None)

    def get(self, path, authorization=None):
        headers = {} if authorization is None else {"Authorization": authorization}
        return self.client.get(path, headers=headers)

    def test_every_data_route_requires_the_token(self):
        paths = [
            path.replace("{code}", "PL").replace("{team_id}", "57").replace(
                "{match_id}", "1"
            )
            for path in self.client.app.openapi()["paths"]
            if path.startswith("/v1/")
        ]
        self.assertEqual(len(paths), 9)
        for path in paths:
            with self.subTest(path=path):
                response = self.get(path)
                self.assertEqual(response.status_code, 401)
                self.assertEqual(response.json()["error"]["code"], "unauthorized")
                self.assertEqual(response.headers["WWW-Authenticate"], "Bearer")
                self.assertEqual(
                    self.get(path, f"Bearer {self.TOKEN}").status_code, 200
                )

    def test_wrong_tokens_are_rejected_before_reading_gold(self):
        for value in (
            "", "Bearer", "Bearer ", "Bearer otro", f"Basic {self.TOKEN}",
            self.TOKEN, f"Bearer {self.TOKEN}x", f"Bearer {self.TOKEN[:-1]}",
            "Bearer \u00f1".encode("latin-1"),
        ):
            with self.subTest(value=value):
                self.assertEqual(self.get("/v1/teams", value).status_code, 401)
        self.assertEqual(self.get("/v1/teams?season=abc").status_code, 401)
        self.assertEqual(
            self.get(f"/v1/teams?token={self.TOKEN}").status_code, 401
        )
        self.assertEqual(self.repository.method_calls, [])

    def test_health_and_docs_are_public(self):
        for path in ("/health", "/docs", "/openapi.json"):
            response = self.get(path)
            self.assertEqual(response.status_code, 200)
            self.assertNotIn(self.TOKEN, response.text)

    def test_token_is_mandatory_when_deployed(self):
        with patch.dict("os.environ", ENVIRON, clear=True):
            with self.assertRaisesRegex(ValueError, "GOLD_API_TOKEN"):
                load_token()
            with self.assertRaises(ValueError):
                with TestClient(create_app()):
                    pass
        with patch.dict(
            "os.environ", {**ENVIRON, "GOLD_API_TOKEN": "corto"}, clear=True
        ):
            with self.assertRaises(ValueError) as error:
                load_token()
            self.assertNotIn("corto", str(error.exception))
        with patch.dict(
            "os.environ", {**ENVIRON, "GOLD_API_TOKEN": f" {self.TOKEN}\n"}, clear=True
        ):
            self.assertEqual(load_token(), self.TOKEN)

    def test_token_is_optional_with_local_config(self):
        with patch.dict("os.environ", {}, clear=True), patch("api.main.logger"):
            self.assertIsNone(load_token())


class OpenApiContractTests(unittest.TestCase):
    def test_documented_contract_matches_the_server(self):
        documented = yaml.safe_load(
            (ROOT / "docs" / "api" / "openapi.yaml").read_text(encoding="utf-8")
        )
        generated = create_app(fake_repository()).openapi()

        def resolve(spec, node):
            while "$ref" in node:
                target = spec
                for key in node["$ref"].removeprefix("#/").split("/"):
                    target = target[key]
                node = target
            return node

        def operations(spec, prefix):
            result = {}
            for path, item in spec["paths"].items():
                for method in set(item) & {"get", "post", "put", "patch", "delete"}:
                    operation = item[method]
                    parameters = {}
                    for node in operation.get("parameters", []):
                        node = resolve(spec, node)
                        parameters[node["name"]] = (node["in"], node["required"])
                    route = path if path == "/health" else prefix + path
                    schema = operation["responses"]["200"]["content"][
                        "application/json"
                    ]["schema"]["$ref"]
                    result[route, method] = (
                        operation["operationId"], parameters,
                        sorted(operation["responses"]), schema,
                        operation.get("security", spec.get("security", [])),
                    )
            return result

        self.assertEqual(operations(documented, "/v1"), operations(generated, ""))
        self.assertEqual(
            set(documented["components"]["securitySchemes"]),
            set(generated["components"]["securitySchemes"]),
        )
        for name, schema in documented["components"]["schemas"].items():
            with self.subTest(schema=name):
                other = generated["components"]["schemas"][name]
                self.assertEqual(set(schema["properties"]), set(other["properties"]))
                self.assertEqual(set(schema["required"]), set(other["required"]))


class RepositoryServingTests(unittest.TestCase):
    def test_environment_configuration(self):
        repository = GoldRepository.from_env(ENVIRON)
        self.assertEqual(repository.default_season, 2026)
        self.assertEqual(
            repository._storage_options["AWS_ENDPOINT_URL"],
            "https://cuenta.example.com",
        )
        self.assertEqual(
            repository._table_uri("fact_matches"),
            "s3://football/warehouse/gold/football_data/fact_matches",
        )
        for change in (
            {"GOLD_API_SECRET_KEY": ""},
            {"GOLD_API_ENDPOINT_URL": "https://cuenta.example.com/football"},
            {"GOLD_API_ENDPOINT_URL": "cuenta.example.com"},
            {"GOLD_API_SEASON": "actual"},
        ):
            with self.subTest(change=change), self.assertRaises(ValueError) as error:
                GoldRepository.from_env({**ENVIRON, **change})
            self.assertNotIn("reader-secret", str(error.exception))

    def test_server_prefers_environment_over_config_file(self):
        with patch.dict("os.environ", ENVIRON):
            repository = load_repository()
        self.assertEqual(repository._bucket, "football")
        self.assertEqual(repository._version_check_seconds, 60)

    def test_versions_are_checked_once_per_interval_across_threads(self):
        loads = []
        guard = threading.Lock()

        def load(table_name, columns):
            with guard:
                loads.append(table_name)
            if table_name == "pipeline_freshness":
                rows = [
                    {**dict.fromkeys(columns), "dataset": name, "delta_version": 1}
                    for name in TABLE_COLUMNS
                    if name != "pipeline_freshness"
                ]
                return pd.DataFrame(rows, columns=columns)
            return pd.DataFrame(columns=columns)

        repository = GoldRepository.from_env(ENVIRON, version_check_seconds=60)
        clock = "api.gold_repository.time.monotonic"
        with patch.object(repository, "_load_frame", load):
            with patch(clock, return_value=1000.0):
                with ThreadPoolExecutor(8) as pool:
                    list(pool.map(
                        lambda _: repository.list_competitions(), range(32)
                    ))
                repository.get_freshness()
            self.assertEqual(
                sorted(loads), ["dim_competitions", "pipeline_freshness"]
            )
            with patch(clock, return_value=1061.0):
                repository.list_competitions()
        self.assertEqual(loads.count("pipeline_freshness"), 2)
        self.assertEqual(loads.count("dim_competitions"), 1)

    def test_storage_errors_become_data_unavailable(self):
        repository = GoldRepository.from_env(ENVIRON)
        with patch("api.gold_repository.DeltaTable", side_effect=OSError("red")):
            with self.assertRaises(GoldDataUnavailableError):
                repository.list_competitions()


if __name__ == "__main__":
    unittest.main()

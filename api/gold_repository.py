import configparser
import os
import threading
import time
from collections import OrderedDict
from datetime import datetime
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence, TypeVar
from urllib.parse import quote, urlsplit

import pandas as pd
from deltalake import DeltaTable

from api.models import (
    ApiModel,
    Competition,
    CompetitionsResponse,
    FreshnessRecord,
    FreshnessResponse,
    Match,
    MatchResponse,
    MatchesResponse,
    Scorer,
    ScorersResponse,
    Standing,
    StandingsResponse,
    Team,
    TeamResponse,
    TeamSeasonStats,
    TeamSeasonStatsResponse,
    TeamsResponse,
)

ModelT = TypeVar("ModelT", bound=ApiModel)


TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    "dim_competitions": (
        "competition_code", "season", "competition_id", "competition_name",
        "competition_type", "season_id", "season_start_date",
        "season_end_date", "area_code", "area_name", "format",
        "gold_loaded_at",
    ),
    "dim_teams": (
        "team_id", "name", "short_name", "tla", "founded", "address",
        "venue", "club_colors", "website", "crest_url", "area_id",
        "area_code", "area_name", "coach_id", "coach_name",
        "coach_nationality", "coach_date_of_birth", "last_updated",
        "gold_loaded_at",
    ),
    "bridge_team_competition": (
        "competition_code", "season", "team_id",
    ),
    "fact_matches": (
        "competition_code", "season", "match_id", "utc_date", "status",
        "matchday", "stage", "group_name", "venue", "area_code",
        "area_name", "competition_id", "competition_name",
        "competition_type", "season_start_date", "season_end_date",
        "home_team_id", "home_team_name", "home_team_short_name",
        "home_team_tla", "away_team_id", "away_team_name",
        "away_team_short_name", "away_team_tla", "score_winner",
        "score_duration", "score_full_time_home", "score_full_time_away",
        "score_half_time_home", "score_half_time_away", "phase_scope",
        "result_1x2", "is_finished", "gold_loaded_at",
    ),
    "team_season_stats_calc": (
        "competition_code", "season", "team_id", "phase_scope",
        "venue_scope", "played", "won", "drawn", "lost", "goals_for",
        "goals_against", "goal_difference", "points", "clean_sheets",
        "failed_to_score", "form_last5", "last_match_utc", "is_complete",
        "matches_remaining", "source", "computed_from_max_source_update",
        "computed_at",
    ),
    "standings_official_snapshots": (
        "competition_code", "season", "snapshot_id", "standing_type",
        "stage", "group_name", "group_key", "team_id", "position",
        "played", "won", "draw", "lost", "points", "goals_for",
        "goals_against", "goal_difference", "form", "source_matchday",
        "source", "first_seen_utc", "last_seen_utc",
    ),
    "standings_official_latest": (
        "competition_code", "season", "snapshot_id", "standing_type",
        "stage", "group_name", "group_key", "team_id", "position",
        "played", "won", "draw", "lost", "points", "goals_for",
        "goals_against", "goal_difference", "form", "source_matchday",
        "source", "first_seen_utc", "last_seen_utc",
    ),
    "top_scorers_snapshots": (
        "competition_code", "season", "snapshot_id", "rank_in_source",
        "player_id", "player_name", "nationality", "position", "team_id",
        "played_matches", "goals", "assists", "penalties",
        "limit_requested", "source", "first_seen_utc", "last_seen_utc",
    ),
    "top_scorers_latest": (
        "competition_code", "season", "snapshot_id", "rank_in_source",
        "player_id", "player_name", "nationality", "position", "team_id",
        "played_matches", "goals", "assists", "penalties",
        "limit_requested", "source", "first_seen_utc", "last_seen_utc",
    ),
    "pipeline_freshness": (
        "dataset", "run_id", "last_successful_run_utc",
        "source_max_ingested_at_utc", "row_count", "delta_version",
        "gold_loaded_at",
    ),
}

# Variables de entorno para desplegar la API sin config.conf.
ENV_VARIABLES = {
    "endpoint_url": "GOLD_API_ENDPOINT_URL",
    "bucket": "GOLD_API_BUCKET",
    "root_prefix": "GOLD_API_ROOT_PREFIX",
    "access_key": "GOLD_API_ACCESS_KEY",
    "secret_key": "GOLD_API_SECRET_KEY",
    "season": "GOLD_API_SEASON",
}


class GoldEntityNotFoundError(LookupError):
    pass


class GoldDataUnavailableError(RuntimeError):
    """No se puede leer Gold o sus tablas todavia no estan publicadas."""


class GoldRepository:
    def __init__(
        self,
        bucket: str,
        root_prefix: str,
        storage_options: dict[str, str],
        default_season: int,
        cache_limit: int = 12,
        version_check_seconds: float = 0,
    ) -> None:
        self._bucket = bucket.strip()
        self._root_prefix = root_prefix.strip().strip("/")
        self._storage_options = dict(storage_options)
        self.default_season = int(default_season)
        self._cache_limit = int(cache_limit)
        if not self._bucket or self._cache_limit < 1:
            raise ValueError("bucket y cache_limit deben ser validos.")
        self._cache: OrderedDict[
            tuple[str, tuple[str, ...]], pd.DataFrame
        ] = OrderedDict()
        self._cache_signature: Optional[tuple[tuple[str, int], ...]] = None
        # Con 0 se consultan las versiones en cada lectura.
        self._version_check_seconds = float(version_check_seconds)
        self._freshness: Optional[pd.DataFrame] = None
        self._freshness_checked_at = 0.0
        self._lock = threading.RLock()

    @staticmethod
    def _build_storage_options(
        endpoint_url: str, access_key: str, secret_key: str
    ) -> dict[str, str]:
        return {
            "AWS_ENDPOINT_URL": endpoint_url,
            "AWS_ACCESS_KEY_ID": access_key,
            "AWS_SECRET_ACCESS_KEY": secret_key,
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": str(endpoint_url.lower().startswith("http://")).lower(),
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
        }

    @classmethod
    def from_env(
        cls,
        environ: Optional[Mapping[str, str]] = None,
        cache_limit: int = 12,
        version_check_seconds: float = 0,
    ) -> "GoldRepository":
        source = os.environ if environ is None else environ
        values = {
            key: source.get(variable, "").strip()
            for key, variable in ENV_VARIABLES.items()
        }
        missing = [
            variable
            for key, variable in ENV_VARIABLES.items()
            if key != "root_prefix" and not values[key]
        ]
        if missing:
            raise ValueError(f"Faltan variables de entorno: {', '.join(missing)}.")
        endpoint = urlsplit(values["endpoint_url"])
        if endpoint.scheme.lower() not in {"http", "https"} or not endpoint.netloc:
            raise ValueError(
                "GOLD_API_ENDPOINT_URL debe comenzar con http:// o https://."
            )
        if endpoint.path.strip("/") or endpoint.query or endpoint.fragment:
            raise ValueError(
                "GOLD_API_ENDPOINT_URL no debe incluir el bucket ni otra ruta."
            )
        if not values["season"].isdecimal():
            raise ValueError("GOLD_API_SEASON debe ser un año, por ejemplo 2026.")
        return cls(
            bucket=values["bucket"],
            root_prefix=values["root_prefix"],
            storage_options=cls._build_storage_options(
                values["endpoint_url"].rstrip("/"),
                values["access_key"],
                values["secret_key"],
            ),
            default_season=int(values["season"]),
            cache_limit=cache_limit,
            version_check_seconds=version_check_seconds,
        )

    @classmethod
    def from_config(
        cls,
        config_path: Optional[Path] = None,
        cache_limit: int = 12,
        version_check_seconds: float = 0,
    ) -> "GoldRepository":
        if config_path is None:
            config_path = (
                Path(__file__).resolve().parents[1]
                / "config"
                / "config.conf"
            )
        config_path = Path(config_path)
        if not config_path.is_file():
            raise FileNotFoundError(f"No existe la configuracion: {config_path}")

        config = configparser.ConfigParser()
        config.read(config_path, encoding="utf-8")
        for section in ("minio", "pipeline", "gold_api_readonly"):
            if section not in config:
                raise ValueError(f"Falta la seccion [{section}] en config.conf.")

        minio = config["minio"]
        readonly = config["gold_api_readonly"]
        endpoint_url = minio.get("endpoint_url", "").strip().rstrip("/")
        bucket = minio.get("bucket", "").strip()
        root_prefix = minio.get("root_prefix", "").strip().strip("/")
        access_key = readonly.get("access_key", "").strip()
        secret_key = readonly.get("secret_key", "").strip()
        secure = minio.getboolean("secure", fallback=False)
        if not all((endpoint_url, bucket, access_key, secret_key)):
            raise ValueError(
                "Completa MinIO y las credenciales de [gold_api_readonly]."
            )
        if not endpoint_url.lower().startswith(("http://", "https://")):
            raise ValueError("minio.endpoint_url debe comenzar con http:// o https://.")
        if secure != endpoint_url.lower().startswith("https://"):
            raise ValueError("minio.secure debe coincidir con el esquema del endpoint.")

        return cls(
            bucket=bucket,
            root_prefix=root_prefix,
            storage_options=cls._build_storage_options(
                endpoint_url, access_key, secret_key
            ),
            default_season=config["pipeline"].getint("season"),
            cache_limit=cache_limit,
            version_check_seconds=version_check_seconds,
        )

    def _table_uri(self, table_name: str) -> str:
        if table_name not in TABLE_COLUMNS:
            raise ValueError(f"Tabla Gold no permitida: {table_name}")
        object_path = quote(
            f"{self._root_prefix}/gold/football_data/{table_name}".strip("/"),
            safe="/",
        )
        return f"s3://{self._bucket}/{object_path}"

    def _load_frame(
        self, table_name: str, columns: Sequence[str]
    ) -> pd.DataFrame:
        table_uri = self._table_uri(table_name)
        try:
            return DeltaTable(
                table_uri, storage_options=self._storage_options
            ).to_pandas(columns=list(columns), engine="datafusion")
        except Exception as error:
            raise GoldDataUnavailableError(
                f"No se pudo leer la tabla Gold {table_name}."
            ) from error

    def _refresh_cache_if_changed(self) -> None:
        if (
            self._freshness is not None
            and time.monotonic() - self._freshness_checked_at
            < self._version_check_seconds
        ):
            return
        freshness = self._load_frame(
            "pipeline_freshness", TABLE_COLUMNS["pipeline_freshness"]
        )
        versions = {
            str(row.dataset): (
                None if pd.isna(row.delta_version) else int(row.delta_version)
            )
            for row in freshness.itertuples(index=False)
        }
        expected_tables = set(TABLE_COLUMNS) - {"pipeline_freshness"}
        missing_tables = expected_tables - set(versions)
        if missing_tables:
            raise GoldDataUnavailableError(
                "pipeline_freshness no informa versiones Delta para "
                f"{sorted(missing_tables)}."
            )
        unversioned_tables = sorted(
            table_name
            for table_name in expected_tables
            if versions[table_name] is None
        )
        if unversioned_tables:
            raise GoldDataUnavailableError(
                "pipeline_freshness informa tablas Gold sin version Delta: "
                f"{unversioned_tables}."
            )
        signature = tuple(
            sorted(
                (table_name, version)
                for table_name, version in versions.items()
                if version is not None
            )
        )
        if signature != self._cache_signature:
            self._cache.clear()
            self._cache_signature = signature
        self._freshness = freshness
        self._freshness_checked_at = time.monotonic()

    def _read_frame(
        self, table_name: str, columns: Optional[Sequence[str]] = None
    ) -> pd.DataFrame:
        selected_columns = tuple(columns or TABLE_COLUMNS[table_name])
        allowed_columns = set(TABLE_COLUMNS[table_name])
        if not set(selected_columns).issubset(allowed_columns):
            raise ValueError(f"Proyeccion invalida para la tabla {table_name}.")
        # El servidor HTTP atiende en varios hilos y comparte este cache.
        with self._lock:
            self._refresh_cache_if_changed()
            if table_name == "pipeline_freshness":
                return self._freshness.loc[:, list(selected_columns)].copy(deep=True)
            key = (table_name, selected_columns)
            if key in self._cache:
                self._cache.move_to_end(key)
                return self._cache[key].copy(deep=True)
            frame = self._load_frame(table_name, selected_columns)
            self._cache[key] = frame
            while len(self._cache) > self._cache_limit:
                self._cache.popitem(last=False)
            return frame.copy(deep=True)

    @staticmethod
    def _normalize_code(competition_code: str) -> str:
        code = str(competition_code).strip().upper()
        if not code:
            raise ValueError("competition_code no puede estar vacio.")
        return code

    @staticmethod
    def _utc_datetime(value: Any) -> Optional[datetime]:
        if value is None:
            return None
        timestamp = pd.Timestamp(value)
        if timestamp.tzinfo is None:
            timestamp = timestamp.tz_localize("UTC")
        else:
            timestamp = timestamp.tz_convert("UTC")
        return timestamp.to_pydatetime()

    @classmethod
    def _clean_value(cls, value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, (list, tuple)):
            return [cls._clean_value(item) for item in value]
        if pd.isna(value):
            return None
        if isinstance(value, (pd.Timestamp, datetime)):
            return cls._utc_datetime(value)
        if hasattr(value, "item"):
            return cls._clean_value(value.item())
        return value

    @classmethod
    def _records(cls, frame: pd.DataFrame) -> list[dict[str, Any]]:
        return [
            {
                column: cls._clean_value(value)
                for column, value in row.items()
            }
            for row in frame.to_dict(orient="records")
        ]

    @classmethod
    def _models(
        cls, model_type: type[ModelT], frame: pd.DataFrame
    ) -> list[ModelT]:
        return [model_type.model_validate(row) for row in cls._records(frame)]

    @classmethod
    def _data_as_of(
        cls, frame: pd.DataFrame, column: str
    ) -> Optional[datetime]:
        if frame.empty or column not in frame.columns:
            return None
        values = pd.to_datetime(frame[column], utc=True, errors="coerce").dropna()
        if values.empty:
            return None
        return cls._utc_datetime(values.max())

    @staticmethod
    def _filter_season(frame: pd.DataFrame, season: int) -> pd.DataFrame:
        return frame.loc[frame["season"].eq(int(season))].copy()

    def list_competitions(
        self, season: Optional[int] = None
    ) -> CompetitionsResponse:
        selected_season = self.default_season if season is None else int(season)
        frame = self._filter_season(
            self._read_frame("dim_competitions"), selected_season
        ).sort_values("competition_code", kind="stable")
        return CompetitionsResponse(
            source="gold",
            data_as_of=self._data_as_of(frame, "gold_loaded_at"),
            items=self._models(Competition, frame.drop(columns="gold_loaded_at")),
        )

    def list_teams(
        self,
        competition_code: Optional[str] = None,
        season: Optional[int] = None,
    ) -> TeamsResponse:
        selected_season = self.default_season if season is None else int(season)
        teams = self._read_frame("dim_teams")
        bridge = self._filter_season(
            self._read_frame("bridge_team_competition"), selected_season
        )
        if competition_code is not None:
            code = self._normalize_code(competition_code)
            bridge = bridge.loc[bridge["competition_code"].eq(code)]
        team_codes = (
            bridge.groupby("team_id")["competition_code"]
            .agg(lambda values: sorted(set(values)))
            .to_dict()
        )
        teams = teams.loc[teams["team_id"].isin(team_codes)].copy()
        teams["competition_codes"] = teams["team_id"].map(team_codes)
        teams = teams.sort_values(["name", "team_id"], kind="stable")
        return TeamsResponse(
            source="gold",
            data_as_of=self._data_as_of(teams, "gold_loaded_at"),
            items=self._models(
                Team, teams.drop(columns="gold_loaded_at")
            ),
        )

    def get_team(
        self, team_id: int, season: Optional[int] = None
    ) -> TeamResponse:
        selected_season = self.default_season if season is None else int(season)
        team_id = int(team_id)
        teams = self._read_frame("dim_teams")
        bridge = self._filter_season(
            self._read_frame("bridge_team_competition"), selected_season
        )
        team = teams.loc[teams["team_id"].eq(team_id)].copy()
        codes = sorted(
            set(bridge.loc[bridge["team_id"].eq(team_id), "competition_code"])
        )
        if team.empty or not codes:
            raise GoldEntityNotFoundError(f"No existe el equipo {team_id}.")
        team["competition_codes"] = [codes] * len(team)
        data_as_of = self._data_as_of(team, "gold_loaded_at")
        item = self._models(
            Team, team.drop(columns="gold_loaded_at")
        )[0]
        return TeamResponse(source="gold", data_as_of=data_as_of, team=item)

    def list_matches(
        self,
        competition_code: Optional[str] = None,
        season: Optional[int] = None,
        status: Optional[str] = None,
        date_from: Optional[datetime] = None,
        date_to: Optional[datetime] = None,
    ) -> MatchesResponse:
        selected_season = self.default_season if season is None else int(season)
        frame = self._filter_season(
            self._read_frame("fact_matches"), selected_season
        )
        if competition_code is not None:
            code = self._normalize_code(competition_code)
            frame = frame.loc[frame["competition_code"].eq(code)]
        if status is not None:
            frame = frame.loc[
                frame["status"].eq(str(status).strip().upper())
            ]
        start = self._utc_datetime(date_from)
        end = self._utc_datetime(date_to)
        if start is not None and end is not None and start > end:
            raise ValueError("date_from no puede ser posterior a date_to.")
        if start is not None:
            frame = frame.loc[
                pd.to_datetime(frame["utc_date"], utc=True).ge(start)
            ]
        if end is not None:
            frame = frame.loc[
                pd.to_datetime(frame["utc_date"], utc=True).le(end)
            ]
        frame = frame.sort_values(
            ["utc_date", "match_id"], kind="stable"
        )
        return MatchesResponse(
            source="gold",
            data_as_of=self._data_as_of(frame, "gold_loaded_at"),
            items=self._models(
                Match, frame.drop(columns="gold_loaded_at")
            ),
        )

    def get_match(
        self, match_id: int, season: Optional[int] = None
    ) -> MatchResponse:
        selected_season = self.default_season if season is None else int(season)
        frame = self._filter_season(
            self._read_frame("fact_matches"), selected_season
        )
        match = frame.loc[frame["match_id"].eq(int(match_id))].copy()
        if match.empty:
            raise GoldEntityNotFoundError(f"No existe el partido {match_id}.")
        data_as_of = self._data_as_of(match, "gold_loaded_at")
        item = self._models(
            Match, match.drop(columns="gold_loaded_at")
        )[0]
        return MatchResponse(source="gold", data_as_of=data_as_of, match=item)

    def get_team_stats(
        self,
        competition_code: str,
        season: Optional[int] = None,
        is_complete: Optional[bool] = None,
    ) -> TeamSeasonStatsResponse:
        code = self._normalize_code(competition_code)
        selected_season = self.default_season if season is None else int(season)
        frame = self._read_frame("team_season_stats_calc")
        frame = frame.loc[
            frame["competition_code"].eq(code)
            & frame["season"].eq(selected_season)
        ].copy()
        if is_complete is not None:
            frame = frame.loc[frame["is_complete"].eq(bool(is_complete))]
        frame = frame.sort_values(
            ["phase_scope", "venue_scope", "team_id"], kind="stable"
        )
        return TeamSeasonStatsResponse(
            source="calculated",
            data_as_of=self._data_as_of(
                frame, "computed_from_max_source_update"
            ),
            items=self._models(TeamSeasonStats, frame),
        )

    def _official_snapshot_frame(
        self,
        latest_table,
        snapshot_table,
        competition_code,
        season,
        as_of,
    ) -> pd.DataFrame:
        if as_of is None:
            frame = self._read_frame(latest_table)
        else:
            frame = self._read_frame(snapshot_table)
            frame = frame.loc[
                frame["competition_code"].eq(competition_code)
                & frame["season"].eq(season)
            ].copy()
            if frame.empty:
                return frame
            cutoff = self._utc_datetime(as_of)
            first_seen = pd.to_datetime(frame["first_seen_utc"], utc=True)
            frame = frame.loc[first_seen.le(cutoff)].copy()
            if frame.empty:
                return frame
            latest_seen = pd.to_datetime(
                frame["first_seen_utc"], utc=True
            ).max()
            snapshot_ids = frame.loc[
                pd.to_datetime(frame["first_seen_utc"], utc=True).eq(
                    latest_seen
                ),
                "snapshot_id",
            ].dropna().unique()
            if len(snapshot_ids) != 1:
                raise ValueError(
                    "Hay varios snapshots oficiales con el mismo first_seen_utc."
                )
            frame = frame.loc[
                frame["snapshot_id"].eq(snapshot_ids[0])
            ].copy()
        return frame.loc[
            frame["competition_code"].eq(competition_code)
            & frame["season"].eq(season)
        ].copy()

    def get_standings(
        self,
        competition_code: str,
        season: Optional[int] = None,
        as_of: Optional[datetime] = None,
        standing_type: Optional[str] = "TOTAL",
        stage: Optional[str] = None,
        group_name: Optional[str] = None,
    ) -> StandingsResponse:
        code = self._normalize_code(competition_code)
        selected_season = self.default_season if season is None else int(season)
        frame = self._official_snapshot_frame(
            "standings_official_latest",
            "standings_official_snapshots",
            code,
            selected_season,
            as_of,
        )
        if standing_type is not None:
            frame = frame.loc[
                frame["standing_type"].eq(str(standing_type).strip().upper())
            ]
        if stage is not None:
            frame = frame.loc[frame["stage"].eq(str(stage).strip().upper())]
        if group_name is not None:
            frame = frame.loc[frame["group_name"].eq(group_name)]
        frame = frame.sort_values(
            ["position", "stage", "group_key"], kind="stable"
        )
        safe_frame = frame.drop(
            columns=["snapshot_id", "group_key"], errors="ignore"
        )
        return StandingsResponse(
            source="official",
            data_as_of=self._data_as_of(frame, "first_seen_utc"),
            as_of=self._utc_datetime(as_of),
            items=self._models(Standing, safe_frame),
        )

    def get_scorers(
        self,
        competition_code: str,
        season: Optional[int] = None,
        as_of: Optional[datetime] = None,
    ) -> ScorersResponse:
        code = self._normalize_code(competition_code)
        selected_season = self.default_season if season is None else int(season)
        frame = self._official_snapshot_frame(
            "top_scorers_latest",
            "top_scorers_snapshots",
            code,
            selected_season,
            as_of,
        ).sort_values(["rank_in_source", "player_id"], kind="stable")
        safe_frame = frame.drop(columns="snapshot_id", errors="ignore")
        return ScorersResponse(
            source="official",
            data_as_of=self._data_as_of(frame, "first_seen_utc"),
            as_of=self._utc_datetime(as_of),
            items=self._models(Scorer, safe_frame),
        )

    def get_freshness(self) -> FreshnessResponse:
        frame = self._read_frame("pipeline_freshness")
        frame = frame.sort_values("dataset", kind="stable")
        safe_frame = frame[
            [
                "dataset", "last_successful_run_utc",
                "source_max_ingested_at_utc", "row_count",
            ]
        ].rename(
            columns={"source_max_ingested_at_utc": "source_data_as_of"}
        )
        data_as_of = self._data_as_of(frame, "gold_loaded_at")
        return FreshnessResponse(
            source="gold",
            data_as_of=data_as_of,
            items=self._models(FreshnessRecord, safe_frame),
        )

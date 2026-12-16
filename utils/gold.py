import json

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from utils.silver import MATCH_COLUMNS, TEAM_COLUMNS, dataframe_to_arrow


GOLD_BASE_TRANSFORM_VERSION = 1
TEAM_STATS_TRANSFORM_VERSION = 1
OFFICIAL_SNAPSHOTS_TRANSFORM_VERSION = 1
STAGE_PHASE_MAPPING_VERSION = 1
KNOCKOUT_GOALS_VERIFIED = False
STAGE_PHASE_MAP = {
    ("CL", "LEAGUE_STAGE"): "LEAGUE",
    ("PL", "REGULAR_SEASON"): "LEAGUE",
}
COMPETITION_FORMATS = {
    "CL": "LEAGUE_PHASE_36",
    "PL": "REGULAR_SEASON",
}

DIM_COMPETITION_COLUMNS = [
    "competition_code", "season", "competition_id", "competition_name",
    "competition_type", "season_id", "season_start_date", "season_end_date",
    "area_code", "area_name", "format", "gold_loaded_at",
]

DIM_TEAM_COLUMNS = [
    "team_id", "name", "short_name", "tla", "founded", "address", "venue",
    "club_colors", "website", "crest_url", "area_id", "area_code",
    "area_name", "coach_id", "coach_name", "coach_nationality",
    "coach_date_of_birth", "last_updated", "gold_loaded_at",
]

BRIDGE_TEAM_COMPETITION_COLUMNS = [
    "competition_code", "season", "team_id", "gold_loaded_at",
]

REF_STAGE_PHASE_COLUMNS = [
    "competition_code", "stage", "phase_scope", "mapping_version",
    "gold_loaded_at",
]

TEAM_SEASON_STATS_COLUMNS = [
    "competition_code", "season", "team_id", "phase_scope", "venue_scope",
    "played", "won", "drawn", "lost", "goals_for", "goals_against",
    "goal_difference", "points", "clean_sheets", "failed_to_score",
    "form_last5", "last_match_utc", "is_complete", "matches_remaining",
    "source", "computed_from_max_source_update", "computed_at",
    "gold_loaded_at",
]

STANDINGS_OFFICIAL_COLUMNS = [
    "competition_code", "season", "snapshot_id", "standing_type", "stage",
    "group_name", "group_key", "team_id", "position", "played", "won",
    "draw", "lost", "points", "goals_for", "goals_against",
    "goal_difference", "form", "source_matchday", "source",
    "first_seen_utc", "last_seen_utc", "content_sha256", "gold_loaded_at",
]
STANDINGS_SNAPSHOT_KEYS = [
    "competition_code", "season", "snapshot_id", "standing_type", "stage",
    "group_key", "team_id",
]

TOP_SCORERS_COLUMNS = [
    "competition_code", "season", "snapshot_id", "rank_in_source", "player_id",
    "player_name", "nationality", "position", "team_id", "played_matches",
    "goals", "assists", "penalties", "limit_requested", "source",
    "first_seen_utc", "last_seen_utc", "content_sha256", "gold_loaded_at",
]
TOP_SCORERS_SNAPSHOT_KEYS = [
    "competition_code", "season", "snapshot_id", "player_id",
]

STANDINGS_RECONCILIATION_COLUMNS = [
    "competition_code", "season", "team_id", "calculated_source",
    "official_source", "calculated_played", "official_played", "played_diff",
    "calculated_points", "official_points", "points_diff",
    "calculated_goals_for", "official_goals_for", "goals_for_diff",
    "calculated_goals_against", "official_goals_against", "goals_against_diff",
    "official_snapshot_id", "official_as_of",
    "computed_from_max_source_update", "status", "gold_loaded_at",
]

DQ_RESULTS_COLUMNS = [
    "run_id", "check_name", "severity", "status", "detail", "gold_loaded_at",
]

PIPELINE_FRESHNESS_COLUMNS = [
    "dataset", "run_id", "last_successful_run_utc",
    "source_max_ingested_at_utc", "row_count", "delta_version",
    "gold_loaded_at",
]

GOLD_FRESHNESS_SOURCES = {
    "dim_competitions": ("matches",),
    "dim_teams": ("teams",),
    "bridge_team_competition": ("teams",),
    "ref_stage_phase": ("matches",),
    "fact_matches": ("matches",),
    "team_season_stats_calc": ("matches",),
    "standings_official_snapshots": ("standings",),
    "standings_official_latest": ("standings",),
    "top_scorers_snapshots": ("scorers",),
    "top_scorers_latest": ("scorers",),
    "standings_reconciliation": ("matches", "standings"),
}

FACT_MATCH_COLUMNS = [
    *MATCH_COLUMNS, "phase_scope", "result_1x2", "is_finished",
    "source_last_updated", "gold_loaded_at",
]

_TEAM_INTEGER_COLUMNS = {
    "team_id", "founded", "area_id", "coach_id",
}
_MATCH_INTEGER_COLUMNS = {
    "season", "match_id", "matchday", "area_id", "competition_id",
    "season_id", "home_team_id", "away_team_id",
    "score_full_time_home", "score_full_time_away",
    "score_half_time_home", "score_half_time_away",
}
_SCORE_COLUMNS = [
    "score_full_time_home", "score_full_time_away",
    "score_half_time_home", "score_half_time_away",
]
_FULL_TIME_COLUMNS = ["score_full_time_home", "score_full_time_away"]
_RESULT_BY_WINNER = {
    "HOME_TEAM": "HOME_WIN",
    "DRAW": "DRAW",
    "AWAY_TEAM": "AWAY_WIN",
}


def gold_scope_signature(competitions, season):
    return json.dumps(
        {
            "competitions": sorted(
                {str(code).strip().upper() for code in competitions}
            ),
            "season": int(season),
            "base_transform_version": GOLD_BASE_TRANSFORM_VERSION,
            "team_stats_transform_version": TEAM_STATS_TRANSFORM_VERSION,
            "official_snapshots_transform_version": (
                OFFICIAL_SNAPSHOTS_TRANSFORM_VERSION
            ),
            "stage_phase_mapping_version": STAGE_PHASE_MAPPING_VERSION,
            "knockout_goals_verified": KNOCKOUT_GOALS_VERIFIED,
        },
        sort_keys=True,
    )


def merge_gold_table(uri, frame, key_columns, storage_options=None):
    if frame.empty:
        raise ValueError("No se publican tablas Gold vacias.")
    if frame.duplicated(subset=key_columns).any():
        raise ValueError("El lote Gold contiene claves duplicadas.")
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        raise FileNotFoundError(
            f"No existe la tabla Gold {uri}; ejecuta primero la carga completa."
        )

    predicate = " AND ".join(
        f"t.{column} = s.{column}" for column in key_columns
    )
    return (
        DeltaTable(uri, storage_options=storage_options)
        .merge(
            source=dataframe_to_arrow(frame),
            predicate=predicate,
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )


def merge_gold_snapshot_table(uri, frame, key_columns, storage_options=None):
    if frame.empty:
        return {"status": "sin snapshots nuevos para escribir"}
    if frame.duplicated(subset=key_columns).any():
        raise ValueError("El lote Gold contiene claves de snapshot duplicadas.")
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        write_deltalake(
            uri,
            dataframe_to_arrow(frame),
            mode="append",
            storage_options=storage_options,
        )
        return {"status": "tabla creada", "filas": len(frame)}

    predicate = " AND ".join(
        f"t.{column} = s.{column}" for column in key_columns
    )
    return (
        DeltaTable(uri, storage_options=storage_options)
        .merge(
            source=dataframe_to_arrow(frame),
            predicate=predicate,
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update(
            {"last_seen_utc": "s.last_seen_utc"},
            predicate="s.last_seen_utc > t.last_seen_utc",
        )
        .when_not_matched_insert_all()
        .execute()
    )


def upsert_gold_table(uri, frame, key_columns, storage_options=None):
    if frame.empty:
        raise ValueError("No se publican tablas Gold vacias.")
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        write_deltalake(
            uri,
            dataframe_to_arrow(frame),
            mode="overwrite",
            storage_options=storage_options,
        )
        return {"status": "tabla creada", "filas": len(frame)}
    return merge_gold_table(uri, frame, key_columns, storage_options)


def load_gold_checkpoints(uri, storage_options=None):
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        raise FileNotFoundError(
            "No existen checkpoints Gold; ejecuta primero la carga completa."
        )
    rows = (
        DeltaTable(uri, storage_options=storage_options)
        .to_pyarrow_table(engine="datafusion")
        .to_pylist()
    )
    return {row["source_name"]: row for row in rows}


def save_gold_checkpoint(
    uri,
    source_name,
    source_version,
    scope_signature,
    processed_at_utc=None,
    storage_options=None,
):
    checkpoint = {
        "source_name": source_name,
        "source_version": int(source_version),
        "scope_signature": scope_signature,
        "processed_at_utc": (
            pd.Timestamp.now(tz="UTC")
            if processed_at_utc is None
            else pd.Timestamp(processed_at_utc)
        ),
    }
    if checkpoint["processed_at_utc"].tzinfo is None:
        checkpoint["processed_at_utc"] = checkpoint[
            "processed_at_utc"
        ].tz_localize("UTC")
    else:
        checkpoint["processed_at_utc"] = checkpoint[
            "processed_at_utc"
        ].tz_convert("UTC")

    source = pa.Table.from_pylist([checkpoint])
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        write_deltalake(uri, source, storage_options=storage_options)
        return
    (
        DeltaTable(uri, storage_options=storage_options)
        .merge(
            source=source,
            predicate="t.source_name = s.source_name",
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute()
    )


def _utc_timestamp(value):
    timestamp = pd.Timestamp.now(tz="UTC") if value is None else pd.Timestamp(value)
    if timestamp.tzinfo is None:
        return timestamp.tz_localize("UTC")
    return timestamp.tz_convert("UTC")


def _require_columns(frame, columns, source_name):
    missing = sorted(set(columns) - set(frame.columns))
    if missing:
        raise ValueError(
            f"{source_name} no contiene columnas requeridas: {', '.join(missing)}."
        )


def _scope_source(frame, competitions, season, source_name):
    required = ["competition_code", "season"]
    _require_columns(frame, required, source_name)
    if frame.empty:
        raise ValueError(f"{source_name} no contiene filas.")

    codes = frame["competition_code"].astype("string").str.strip().str.upper()
    seasons = pd.to_numeric(frame["season"], errors="coerce")
    if codes.isna().any() or codes.eq("").any() or seasons.isna().any():
        raise ValueError(
            f"{source_name} contiene claves competition_code/season invalidas."
        )

    scope = {str(code).strip().upper() for code in competitions}
    mask = codes.isin(scope) & seasons.eq(int(season))
    scoped = frame.loc[mask].copy()
    if scoped.empty:
        raise ValueError(
            f"{source_name} no contiene filas para {sorted(scope)}, temporada {season}."
        )
    scoped["competition_code"] = codes.loc[mask].astype("string[pyarrow]")
    scoped["season"] = seasons.loc[mask].astype("int64")
    return scoped


def _normalize_text_columns(frame, columns):
    for column in columns:
        values = frame[column].astype("string[pyarrow]").str.strip()
        frame[column] = values.mask(values.eq(""), pd.NA)
    return frame


def _cast_integer_columns(frame, columns):
    for column in columns:
        values = pd.to_numeric(frame[column], errors="raise")
        fractional = values.dropna().mod(1).ne(0)
        if fractional.any():
            raise ValueError(f"{column} contiene valores que no son enteros.")
        frame[column] = values.astype("Int64")
    return frame


def _require_non_null(frame, columns, table_name):
    invalid = frame[columns].isna().any(axis=1)
    if invalid.any():
        raise ValueError(
            f"{table_name} contiene {int(invalid.sum())} filas con claves nulas."
        )


def _require_unique(frame, keys, table_name):
    duplicated = frame.duplicated(subset=keys, keep=False)
    if duplicated.any():
        raise ValueError(
            f"{table_name} contiene {int(duplicated.sum())} filas con claves duplicadas: "
            f"{keys}."
        )


def _single_competition_value(group, column, competition_code, season):
    values = group[column].drop_duplicates()
    if len(values) != 1:
        raise ValueError(
            f"matches_current tiene valores inconsistentes para {column}, "
            f"{competition_code}, temporada {season}."
        )
    return values.iloc[0]


def _build_dim_competitions(matches, competition_formats, gold_loaded_at):
    source_columns = [
        "competition_id", "competition_name", "competition_type", "season_id",
        "season_start_date", "season_end_date", "area_code", "area_name",
    ]
    records = []
    for (competition_code, season), group in matches.groupby(
        ["competition_code", "season"], sort=True, dropna=False
    ):
        if competition_code not in competition_formats:
            raise ValueError(
                f"No hay formato configurado para {competition_code}."
            )
        record = {
            "competition_code": competition_code,
            "season": season,
            "format": competition_formats[competition_code],
            "gold_loaded_at": gold_loaded_at,
        }
        for column in source_columns:
            record[column] = _single_competition_value(
                group, column, competition_code, season
            )
        records.append(record)

    frame = pd.DataFrame(records, columns=DIM_COMPETITION_COLUMNS)
    frame = _cast_integer_columns(frame, ["season", "competition_id", "season_id"])
    frame = _normalize_text_columns(
        frame,
        [
            "competition_code", "competition_name", "competition_type",
            "area_code", "area_name", "format",
        ],
    )
    frame["gold_loaded_at"] = pd.to_datetime(
        frame["gold_loaded_at"], utc=True, errors="raise"
    )
    return frame


def _build_dim_teams(teams, gold_loaded_at):
    team_columns = [
        "team_id", "name", "short_name", "tla", "founded", "address", "venue",
        "club_colors", "website", "crest", "area_id", "area_code", "area_name",
        "coach_id", "coach_name", "coach_nationality", "coach_date_of_birth",
        "last_updated",
    ]
    teams = teams.copy()
    teams["last_updated"] = pd.to_datetime(
        teams["last_updated"], utc=True, errors="raise"
    )
    frame = teams.sort_values(
        ["team_id", "last_updated", "competition_code", "season"],
        ascending=True,
        na_position="first",
        kind="stable",
    ).drop_duplicates(subset=["team_id"], keep="last")
    frame = frame[team_columns].rename(columns={"crest": "crest_url"}).copy()
    frame["gold_loaded_at"] = gold_loaded_at
    frame = _cast_integer_columns(frame, _TEAM_INTEGER_COLUMNS)
    frame = _normalize_text_columns(
        frame,
        [
            "name", "short_name", "tla", "address", "venue", "club_colors",
            "website", "crest_url", "area_code", "area_name", "coach_name",
            "coach_nationality",
        ],
    )
    frame["last_updated"] = pd.to_datetime(
        frame["last_updated"], utc=True, errors="raise"
    )
    frame["gold_loaded_at"] = pd.to_datetime(
        frame["gold_loaded_at"], utc=True, errors="raise"
    )
    return frame[DIM_TEAM_COLUMNS]


def _build_ref_stage_phase(competitions, stage_phase_map, mapping_version, loaded_at):
    records = []
    competition_scope = {str(code).strip().upper() for code in competitions}
    for (competition_code, stage), phase_scope in sorted(stage_phase_map.items()):
        competition_code = str(competition_code).strip().upper()
        stage = str(stage).strip()
        if competition_code not in competition_scope:
            continue
        if phase_scope not in {"LEAGUE", "KNOCKOUT"}:
            raise ValueError(
                f"phase_scope invalido para {competition_code}/{stage}: {phase_scope}."
            )
        records.append(
            {
                "competition_code": competition_code,
                "stage": stage,
                "phase_scope": phase_scope,
                "mapping_version": mapping_version,
                "gold_loaded_at": loaded_at,
            }
        )
    frame = pd.DataFrame(records, columns=REF_STAGE_PHASE_COLUMNS)
    frame = _cast_integer_columns(frame, ["mapping_version"])
    frame = _normalize_text_columns(
        frame, ["competition_code", "stage", "phase_scope"]
    )
    frame["gold_loaded_at"] = pd.to_datetime(
        frame["gold_loaded_at"], utc=True, errors="raise"
    )
    return frame


def _build_fact_matches(matches, stage_phase_map, gold_loaded_at):
    frame = matches.copy()
    mapping = {
        (str(code).strip().upper(), str(stage).strip()): scope
        for (code, stage), scope in stage_phase_map.items()
    }
    stage_keys = list(zip(frame["competition_code"], frame["stage"]))
    unmapped = sorted({key for key in stage_keys if key not in mapping})
    if unmapped:
        raise ValueError(f"Hay stages sin mapear en ref_stage_phase: {unmapped}.")

    frame["phase_scope"] = [mapping[key] for key in stage_keys]
    frame["result_1x2"] = frame["score_winner"].map(_RESULT_BY_WINNER)
    frame["is_finished"] = frame["status"].eq("FINISHED").astype("bool")
    frame["source_last_updated"] = frame["last_updated"]
    frame["gold_loaded_at"] = gold_loaded_at
    frame = _cast_integer_columns(frame, _MATCH_INTEGER_COLUMNS)
    string_columns = [
        column
        for column in MATCH_COLUMNS
        if column not in _MATCH_INTEGER_COLUMNS
        and column not in {
            "utc_date", "last_updated", "ingested_at_utc",
            "coach_date_of_birth", "season_start_date", "season_end_date",
        }
    ]
    frame = _normalize_text_columns(
        frame,
        string_columns + ["phase_scope", "result_1x2"],
    )
    for column in ("utc_date", "last_updated", "ingested_at_utc", "source_last_updated"):
        frame[column] = pd.to_datetime(frame[column], utc=True, errors="raise")
    for column in ("season_start_date", "season_end_date"):
        frame[column] = pd.to_datetime(frame[column], errors="raise").dt.date
    frame["gold_loaded_at"] = pd.to_datetime(
        frame["gold_loaded_at"], utc=True, errors="raise"
    )
    return frame[FACT_MATCH_COLUMNS]


def validate_gold_base(tables):
    required_tables = {
        "dim_competitions",
        "dim_teams",
        "bridge_team_competition",
        "ref_stage_phase",
        "fact_matches",
    }
    missing_tables = required_tables - set(tables)
    if missing_tables:
        raise ValueError(f"Faltan tablas Gold: {sorted(missing_tables)}.")

    unique_keys = {
        "dim_competitions": ["competition_code", "season"],
        "dim_teams": ["team_id"],
        "bridge_team_competition": [
            "competition_code", "season", "team_id",
        ],
        "ref_stage_phase": ["competition_code", "stage"],
        "fact_matches": ["match_id"],
    }
    for table_name, keys in unique_keys.items():
        _require_non_null(tables[table_name], keys, table_name)
        _require_unique(tables[table_name], keys, table_name)

    teams = set(tables["dim_teams"]["team_id"].dropna().astype(int))
    facts = tables["fact_matches"]
    referenced_teams = set(
        facts["home_team_id"].dropna().astype(int)
    ) | set(facts["away_team_id"].dropna().astype(int))
    missing_teams = referenced_teams - teams
    if missing_teams:
        raise ValueError(
            f"fact_matches referencia equipos ausentes en dim_teams: "
            f"{sorted(missing_teams)}."
        )

    stage_keys = set(
        zip(
            tables["ref_stage_phase"]["competition_code"],
            tables["ref_stage_phase"]["stage"],
        )
    )
    fact_stage_keys = set(zip(facts["competition_code"], facts["stage"]))
    if not fact_stage_keys.issubset(stage_keys):
        raise ValueError("fact_matches contiene stages sin mapear.")

    finished = facts["status"].eq("FINISHED")
    missing_full_time = finished & facts[_FULL_TIME_COLUMNS].isna().any(axis=1)
    if missing_full_time.any():
        raise ValueError("Partidos FINISHED sin score_full_time completo.")

    scheduled = facts["status"].eq("SCHEDULED")
    scheduled_with_score = scheduled & facts[_SCORE_COLUMNS].notna().any(axis=1)
    if scheduled_with_score.any():
        raise ValueError("Partidos SCHEDULED con marcador informado.")

    goals = facts[_SCORE_COLUMNS].stack().dropna()
    if goals.lt(0).any():
        raise ValueError("fact_matches contiene goles negativos.")

    league_finished = facts["phase_scope"].eq("LEAGUE") & finished
    for row in facts.loc[league_finished].itertuples(index=False):
        expected_winner = (
            "HOME_TEAM"
            if row.score_full_time_home > row.score_full_time_away
            else "AWAY_TEAM"
            if row.score_full_time_home < row.score_full_time_away
            else "DRAW"
        )
        if row.score_winner != expected_winner:
            raise ValueError(
                f"score_winner incoherente con score_full_time para match_id "
                f"{row.match_id}."
            )

    return True


def _result_for_team(match, team_id):
    winner = match["score_winner"]
    home_team_id = int(match["home_team_id"])
    away_team_id = int(match["away_team_id"])
    if winner == "DRAW":
        return "D"
    if winner == "HOME_TEAM":
        return "W" if home_team_id == team_id else "L"
    if winner == "AWAY_TEAM":
        return "W" if away_team_id == team_id else "L"
    raise ValueError(
        f"Partido FINISHED sin score_winner util para match_id {match['match_id']}."
    )


def _stats_for_team_venue(
    matches,
    competition_code,
    season,
    team_id,
    phase_scope,
    venue_scope,
    computed_at,
    gold_loaded_at,
):
    if venue_scope == "HOME":
        scoped = matches.loc[matches["home_team_id"].eq(team_id)]
    elif venue_scope == "AWAY":
        scoped = matches.loc[matches["away_team_id"].eq(team_id)]
    else:
        scoped = matches.loc[
            matches["home_team_id"].eq(team_id)
            | matches["away_team_id"].eq(team_id)
        ]

    finished = scoped.loc[scoped["status"].eq("FINISHED")].sort_values(
        ["utc_date", "match_id"], kind="stable"
    )
    remaining = scoped.loc[
        ~scoped["status"].isin({"FINISHED", "CANCELLED"})
    ]
    results = [
        _result_for_team(match, team_id)
        for match in finished.to_dict("records")
    ]
    won = results.count("W")
    drawn = results.count("D")
    lost = results.count("L")

    include_goals = phase_scope == "LEAGUE" or KNOCKOUT_GOALS_VERIFIED
    goals_for = 0
    goals_against = 0
    clean_sheets = 0
    failed_to_score = 0
    if include_goals:
        for match in finished.to_dict("records"):
            if int(match["home_team_id"]) == team_id:
                team_goals = int(match["score_full_time_home"])
                opponent_goals = int(match["score_full_time_away"])
            else:
                team_goals = int(match["score_full_time_away"])
                opponent_goals = int(match["score_full_time_home"])
            goals_for += team_goals
            goals_against += opponent_goals
            clean_sheets += int(opponent_goals == 0)
            failed_to_score += int(team_goals == 0)
        goal_difference = goals_for - goals_against
        points = (3 * won) + drawn if phase_scope == "LEAGUE" else None
    else:
        goals_for = None
        goals_against = None
        goal_difference = None
        points = None
        clean_sheets = None
        failed_to_score = None

    source_updates = pd.to_datetime(
        scoped["source_last_updated"], utc=True, errors="raise"
    ).dropna()
    last_match = finished["utc_date"].max() if not finished.empty else pd.NaT
    return {
        "competition_code": competition_code,
        "season": season,
        "team_id": team_id,
        "phase_scope": phase_scope,
        "venue_scope": venue_scope,
        "played": len(finished),
        "won": won,
        "drawn": drawn,
        "lost": lost,
        "goals_for": goals_for,
        "goals_against": goals_against,
        "goal_difference": goal_difference,
        "points": points,
        "clean_sheets": clean_sheets,
        "failed_to_score": failed_to_score,
        "form_last5": "".join(results[-5:]) or None,
        "last_match_utc": last_match,
        "is_complete": remaining.empty,
        "matches_remaining": len(remaining),
        "source": "calculated",
        "computed_from_max_source_update": (
            source_updates.max() if not source_updates.empty else pd.NaT
        ),
        "computed_at": computed_at,
        "gold_loaded_at": gold_loaded_at,
    }


def validate_team_season_stats_calc(frame):
    keys = [
        "competition_code", "season", "team_id", "phase_scope", "venue_scope",
    ]
    _require_non_null(frame, keys, "team_season_stats_calc")
    _require_unique(frame, keys, "team_season_stats_calc")

    for row in frame.itertuples(index=False):
        if row.phase_scope not in {"LEAGUE", "KNOCKOUT"}:
            raise ValueError(f"phase_scope invalido: {row.phase_scope}.")
        if row.won + row.drawn + row.lost != row.played:
            raise ValueError(
                f"W+D+L no coincide con played para team_id {row.team_id}."
            )
        if row.is_complete != (row.matches_remaining == 0):
            raise ValueError(
                f"is_complete no coincide con matches_remaining para "
                f"team_id {row.team_id}."
            )
        if row.phase_scope == "LEAGUE":
            if pd.isna(row.points) or row.points != (3 * row.won + row.drawn):
                raise ValueError(
                    f"points no coincide con 3W+D para team_id {row.team_id}."
                )
        elif not pd.isna(row.points):
            raise ValueError("points debe ser nulo en KNOCKOUT.")

        has_goals = not pd.isna(row.goals_for)
        if has_goals:
            if (
                pd.isna(row.goals_against)
                or pd.isna(row.goal_difference)
                or row.goal_difference != row.goals_for - row.goals_against
            ):
                raise ValueError(
                    f"goal_difference no coincide con GF-GA para team_id "
                    f"{row.team_id}."
                )
        elif not all(
            pd.isna(value)
            for value in (row.goals_against, row.goal_difference)
        ):
            raise ValueError("Las metricas de goles deben ser nulas en conjunto.")
        if row.phase_scope == "KNOCKOUT" and not KNOCKOUT_GOALS_VERIFIED:
            if has_goals or not pd.isna(row.clean_sheets) or not pd.isna(row.failed_to_score):
                raise ValueError(
                    "No se calculan goles de KNOCKOUT sin verificar su semantica."
                )

    total_rows = frame.loc[frame["venue_scope"].eq("TOTAL")]
    for (competition_code, season, phase_scope), group in total_rows.groupby(
        ["competition_code", "season", "phase_scope"], sort=False
    ):
        if group["won"].sum() != group["lost"].sum():
            raise ValueError(
                f"La suma de W y L no coincide en {competition_code}/{season}/{phase_scope}."
            )
        if group["goals_for"].notna().all():
            if group["goals_for"].sum() != group["goals_against"].sum():
                raise ValueError(
                    f"La suma de GF y GA no coincide en "
                    f"{competition_code}/{season}/{phase_scope}."
                )

    additive_columns = [
        "played", "won", "drawn", "lost", "goals_for", "goals_against",
        "goal_difference", "points", "clean_sheets", "failed_to_score",
        "matches_remaining",
    ]
    group_keys = ["competition_code", "season", "team_id", "phase_scope"]
    for key, group in frame.groupby(group_keys, sort=False):
        by_venue = group.set_index("venue_scope")
        if not {"TOTAL", "HOME", "AWAY"}.issubset(by_venue.index):
            raise ValueError(f"Falta un venue_scope para {key}.")
        for column in additive_columns:
            total_value = by_venue.loc["TOTAL", column]
            home_value = by_venue.loc["HOME", column]
            away_value = by_venue.loc["AWAY", column]
            nulls = [pd.isna(value) for value in (total_value, home_value, away_value)]
            if all(nulls):
                continue
            if any(nulls) or total_value != home_value + away_value:
                raise ValueError(
                    f"HOME+AWAY no coincide con TOTAL para {column}, {key}."
                )

    return True


def build_team_season_stats_calc(fact_matches, computed_at=None, gold_loaded_at=None):
    required_columns = [
        "competition_code", "season", "match_id", "utc_date", "status",
        "phase_scope", "home_team_id", "away_team_id", "score_winner",
        "score_full_time_home", "score_full_time_away", "source_last_updated",
    ]
    _require_columns(fact_matches, required_columns, "fact_matches")
    if fact_matches.empty:
        raise ValueError("fact_matches no contiene filas para calcular estadisticas.")

    computed_at = _utc_timestamp(computed_at)
    gold_loaded_at = _utc_timestamp(gold_loaded_at or computed_at)
    records = []
    for (competition_code, season, phase_scope), matches in fact_matches.groupby(
        ["competition_code", "season", "phase_scope"], sort=True
    ):
        team_ids = sorted(
            set(matches["home_team_id"].dropna().astype(int))
            | set(matches["away_team_id"].dropna().astype(int))
        )
        for team_id in team_ids:
            for venue_scope in ("TOTAL", "HOME", "AWAY"):
                records.append(
                    _stats_for_team_venue(
                        matches,
                        competition_code,
                        int(season),
                        team_id,
                        phase_scope,
                        venue_scope,
                        computed_at,
                        gold_loaded_at,
                    )
                )

    frame = pd.DataFrame(records, columns=TEAM_SEASON_STATS_COLUMNS)
    frame = _cast_integer_columns(
        frame,
        [
            "season", "team_id", "played", "won", "drawn", "lost",
            "goals_for", "goals_against", "goal_difference", "points",
            "clean_sheets", "failed_to_score", "matches_remaining",
        ],
    )
    frame = _normalize_text_columns(
        frame,
        [
            "competition_code", "phase_scope", "venue_scope", "form_last5",
            "source",
        ],
    )
    frame["is_complete"] = frame["is_complete"].astype("bool")
    for column in (
        "last_match_utc", "computed_from_max_source_update",
        "computed_at", "gold_loaded_at",
    ):
        frame[column] = pd.to_datetime(frame[column], utc=True, errors="raise")
    validate_team_season_stats_calc(frame)
    return frame[TEAM_SEASON_STATS_COLUMNS]


def _scope_official_source(frame, competitions, season, source_name):
    _require_columns(frame, ["competition_code", "season"], source_name)
    if frame.empty:
        return frame.copy()

    codes = frame["competition_code"].astype("string").str.strip().str.upper()
    seasons = pd.to_numeric(frame["season"], errors="coerce")
    if codes.isna().any() or codes.eq("").any() or seasons.isna().any():
        raise ValueError(f"{source_name} contiene claves de alcance invalidas.")
    competition_scope = {
        str(code).strip().upper() for code in competitions
    }
    mask = codes.isin(competition_scope) & seasons.eq(int(season))
    scoped = frame.loc[mask].copy()
    scoped["competition_code"] = codes.loc[mask].astype("string[pyarrow]")
    scoped["season"] = seasons.loc[mask].astype("int64")
    return scoped


def build_standings_official_snapshots(
    silver_snapshots, competitions, season, gold_loaded_at=None
):
    source_columns = [
        "competition_code", "season", "snapshot_id", "standing_type", "stage",
        "group_name", "group_key", "team_id", "position", "played", "won",
        "draw", "lost", "points", "goals_for", "goals_against",
        "goal_difference", "form", "source_matchday", "first_seen_utc",
        "last_seen_utc", "content_sha256",
    ]
    _require_columns(silver_snapshots, source_columns, "standings_snapshots")
    frame = _scope_official_source(
        silver_snapshots, competitions, season, "standings_snapshots"
    )
    frame = frame[source_columns].copy()
    frame["group_key"] = (
        frame["group_name"].astype("string").str.strip().fillna("NA")
    )
    frame["group_key"] = frame["group_key"].mask(
        frame["group_key"].eq(""), "NA"
    )
    frame["source"] = "official"
    frame["gold_loaded_at"] = _utc_timestamp(gold_loaded_at)
    frame = frame.reindex(columns=STANDINGS_OFFICIAL_COLUMNS)
    frame = _cast_integer_columns(
        frame,
        [
            "season", "team_id", "position", "played", "won", "draw",
            "lost", "points", "goals_for", "goals_against",
            "goal_difference", "source_matchday",
        ],
    )
    frame = _normalize_text_columns(
        frame,
        [
            "competition_code", "snapshot_id", "standing_type", "stage",
            "group_name", "group_key", "form", "source", "content_sha256",
        ],
    )
    for column in ("first_seen_utc", "last_seen_utc", "gold_loaded_at"):
        frame[column] = pd.to_datetime(frame[column], utc=True, errors="raise")
    _require_non_null(frame, STANDINGS_SNAPSHOT_KEYS, "standings_official_snapshots")
    _require_non_null(
        frame,
        [
            "position", "played", "won", "draw", "lost", "points",
            "goals_for", "goals_against", "goal_difference",
            "first_seen_utc", "last_seen_utc", "content_sha256",
        ],
        "standings_official_snapshots",
    )
    _require_unique(
        frame, STANDINGS_SNAPSHOT_KEYS, "standings_official_snapshots"
    )
    validate_standings_official_snapshots(frame)
    return frame[STANDINGS_OFFICIAL_COLUMNS]


def validate_standings_official_snapshots(frame):
    group_keys = [
        "competition_code", "season", "snapshot_id", "standing_type",
        "stage", "group_key",
    ]
    if frame.empty:
        return True
    for key, snapshot in frame.groupby(
        ["competition_code", "season", "snapshot_id"], sort=False, dropna=False
    ):
        if snapshot["content_sha256"].nunique(dropna=False) != 1:
            raise ValueError(f"content_sha256 inconsistente en standings {key}.")
        if snapshot["first_seen_utc"].nunique(dropna=False) != 1:
            raise ValueError(f"first_seen_utc inconsistente en standings {key}.")
    for key, group in frame.groupby(group_keys, sort=False, dropna=False):
        if group["standing_type"].iloc[0] not in {"TOTAL", "HOME", "AWAY"}:
            raise ValueError(
                f"standing_type invalido en snapshot oficial {key}."
            )
        positions = sorted(group["position"].astype(int).tolist())
        if positions != list(range(1, len(group) + 1)):
            raise ValueError(
                f"Posiciones no contiguas en snapshot oficial {key}."
            )
        for row in group.itertuples(index=False):
            if row.played != row.won + row.draw + row.lost:
                raise ValueError(
                    f"played no coincide con W+D+L para team_id {row.team_id}."
                )
            if row.points != (3 * row.won + row.draw):
                raise ValueError(
                    f"points no coincide con 3W+D para team_id {row.team_id}."
                )
            if row.goal_difference != row.goals_for - row.goals_against:
                raise ValueError(
                    f"goal_difference no coincide con GF-GA para "
                    f"team_id {row.team_id}."
                )
            if min(
                row.played, row.won, row.draw, row.lost, row.points,
                row.goals_for, row.goals_against,
            ) < 0:
                raise ValueError(
                    f"Metricas negativas en standings para team_id {row.team_id}."
                )
    return True


def build_top_scorers_snapshots(
    silver_snapshots, competitions, season, gold_loaded_at=None
):
    source_columns = [
        "competition_code", "season", "snapshot_id", "rank_in_source",
        "player_id", "player_name", "nationality", "position", "team_id",
        "played_matches", "goals", "assists", "penalties", "limit_requested",
        "first_seen_utc", "last_seen_utc", "content_sha256",
    ]
    _require_columns(silver_snapshots, source_columns, "scorers_snapshots")
    frame = _scope_official_source(
        silver_snapshots, competitions, season, "scorers_snapshots"
    )
    frame = frame[source_columns].copy()
    frame["source"] = "official"
    frame["gold_loaded_at"] = _utc_timestamp(gold_loaded_at)
    frame = frame.reindex(columns=TOP_SCORERS_COLUMNS)
    frame = _cast_integer_columns(
        frame,
        [
            "season", "rank_in_source", "player_id", "team_id",
            "played_matches", "goals", "assists", "penalties",
            "limit_requested",
        ],
    )
    frame = _normalize_text_columns(
        frame,
        [
            "competition_code", "snapshot_id", "player_name", "nationality",
            "position", "source", "content_sha256",
        ],
    )
    for column in ("first_seen_utc", "last_seen_utc", "gold_loaded_at"):
        frame[column] = pd.to_datetime(frame[column], utc=True, errors="raise")
    _require_non_null(frame, TOP_SCORERS_SNAPSHOT_KEYS, "top_scorers_snapshots")
    _require_non_null(
        frame,
        ["rank_in_source", "goals", "first_seen_utc", "last_seen_utc", "content_sha256"],
        "top_scorers_snapshots",
    )
    _require_unique(frame, TOP_SCORERS_SNAPSHOT_KEYS, "top_scorers_snapshots")
    validate_top_scorers_snapshots(frame)
    return frame[TOP_SCORERS_COLUMNS]


def validate_top_scorers_snapshots(frame):
    group_keys = ["competition_code", "season", "snapshot_id"]
    if frame.empty:
        return True
    for key, group in frame.groupby(group_keys, sort=False, dropna=False):
        if group["content_sha256"].nunique(dropna=False) != 1:
            raise ValueError(f"content_sha256 inconsistente en goleadores {key}.")
        if group["first_seen_utc"].nunique(dropna=False) != 1:
            raise ValueError(f"first_seen_utc inconsistente en goleadores {key}.")
        _require_unique(
            group, ["rank_in_source"], f"top_scorers_snapshots {key}"
        )
        ranked = group.sort_values("rank_in_source", kind="stable")
        goals = ranked["goals"].astype(int).tolist()
        if any(goal < 0 for goal in goals):
            raise ValueError(f"Goles negativos en snapshot de goleadores {key}.")
        if any(previous < current for previous, current in zip(goals, goals[1:])):
            raise ValueError(
                f"Goles crecientes según rank_in_source en snapshot {key}."
            )
        for row in ranked.itertuples(index=False):
            if not pd.isna(row.penalties) and row.goals < row.penalties:
                raise ValueError(
                    f"goals menor que penalties para player_id {row.player_id}."
                )
    return True


def _latest_snapshot_rows(frame, key_columns, as_of=None):
    if frame.empty:
        return frame.copy()
    snapshots = (
        frame.groupby(
            [*key_columns, "snapshot_id"],
            as_index=False,
            dropna=False,
        )["first_seen_utc"]
        .min()
    )
    if as_of is not None:
        cutoff = _utc_timestamp(as_of)
        snapshots = snapshots.loc[snapshots["first_seen_utc"].le(cutoff)]
    if snapshots.empty:
        return frame.iloc[0:0].copy()
    latest = (
        snapshots.sort_values(
            [*key_columns, "first_seen_utc", "snapshot_id"],
            kind="stable",
        )
        .drop_duplicates(subset=key_columns, keep="last")
    )
    return frame.merge(
        latest[[*key_columns, "snapshot_id"]],
        on=[*key_columns, "snapshot_id"],
        how="inner",
        validate="many_to_one",
    )


def build_gold_official_tables(
    standings_source,
    scorers_source,
    competitions,
    season,
    gold_loaded_at=None,
    as_of=None,
):
    loaded_at = _utc_timestamp(gold_loaded_at)
    standings = build_standings_official_snapshots(
        standings_source, competitions, season, loaded_at
    )
    scorers = build_top_scorers_snapshots(
        scorers_source, competitions, season, loaded_at
    )
    expected_competitions = {
        str(code).strip().upper() for code in competitions
    }
    for source_name, frame in (
        ("standings_snapshots", standings),
        ("scorers_snapshots", scorers),
    ):
        available_competitions = set(
            frame["competition_code"].dropna().astype(str).str.upper()
        )
        missing_competitions = expected_competitions - available_competitions
        if missing_competitions:
            raise ValueError(
                f"{source_name} no contiene snapshots para "
                f"{sorted(missing_competitions)}."
            )
    unmapped_stages = sorted(
        {
            (row.competition_code, row.stage)
            for row in standings.itertuples(index=False)
            if (row.competition_code, row.stage) not in STAGE_PHASE_MAP
        }
    )
    if unmapped_stages:
        raise ValueError(
            f"Hay stages de standings sin mapear en ref_stage_phase: "
            f"{unmapped_stages}."
        )
    standings_latest = _latest_snapshot_rows(
        standings, ["competition_code", "season"], as_of=as_of
    )
    scorers_latest = _latest_snapshot_rows(
        scorers, ["competition_code", "season"], as_of=as_of
    )
    return {
        "standings_official_snapshots": standings,
        "standings_official_latest": standings_latest[STANDINGS_OFFICIAL_COLUMNS],
        "top_scorers_snapshots": scorers,
        "top_scorers_latest": scorers_latest[TOP_SCORERS_COLUMNS],
    }


def build_standings_reconciliation(
    team_stats, standings_latest, fact_matches, gold_loaded_at=None
):
    stat_columns = [
        "competition_code", "season", "team_id", "phase_scope",
        "venue_scope", "played", "points", "goals_for", "goals_against",
    ]
    official_columns = [
        "competition_code", "season", "team_id", "standing_type",
        "played", "points", "goals_for", "goals_against", "snapshot_id",
        "first_seen_utc",
    ]
    _require_columns(team_stats, stat_columns, "team_season_stats_calc")
    _require_columns(
        standings_latest, official_columns, "standings_official_latest"
    )
    _require_columns(
        fact_matches,
        [
            "competition_code", "season", "phase_scope", "status",
            "source_last_updated",
        ],
        "fact_matches",
    )
    calculated = team_stats.loc[
        team_stats["phase_scope"].eq("LEAGUE")
        & team_stats["venue_scope"].eq("TOTAL"),
        [
            "competition_code", "season", "team_id", "played", "points",
            "goals_for", "goals_against",
        ],
    ].rename(
        columns={
            "played": "calculated_played",
            "points": "calculated_points",
            "goals_for": "calculated_goals_for",
            "goals_against": "calculated_goals_against",
        }
    )
    official = standings_latest.loc[
        standings_latest["standing_type"].eq("TOTAL"),
        [
            "competition_code", "season", "team_id", "played", "points",
            "goals_for", "goals_against", "snapshot_id", "first_seen_utc",
        ],
    ].rename(
        columns={
            "played": "official_played",
            "points": "official_points",
            "goals_for": "official_goals_for",
            "goals_against": "official_goals_against",
            "snapshot_id": "official_snapshot_id",
            "first_seen_utc": "official_as_of",
        }
    )
    merge_keys = ["competition_code", "season", "team_id"]
    _require_unique(calculated, merge_keys, "calculated league totals")
    _require_unique(official, merge_keys, "official total standings")

    league_facts = fact_matches.loc[
        fact_matches["phase_scope"].eq("LEAGUE")
        & fact_matches["status"].eq("FINISHED")
    ]
    source_updates = (
        league_facts.assign(
            source_last_updated=pd.to_datetime(
                league_facts["source_last_updated"], utc=True, errors="raise"
            )
        )
        .groupby(["competition_code", "season"], as_index=False)[
            "source_last_updated"
        ]
        .max()
        .rename(
            columns={
                "source_last_updated": "computed_from_max_source_update"
            }
        )
    )
    reconciliation = calculated.merge(
        official,
        on=merge_keys,
        how="outer",
        indicator=True,
        validate="one_to_one",
    ).merge(source_updates, on=["competition_code", "season"], how="left")

    comparison_columns = [
        ("played", "calculated_played", "official_played", "played_diff"),
        ("points", "calculated_points", "official_points", "points_diff"),
        (
            "goals_for", "calculated_goals_for", "official_goals_for",
            "goals_for_diff",
        ),
        (
            "goals_against", "calculated_goals_against",
            "official_goals_against", "goals_against_diff",
        ),
    ]
    for _, calculated_column, official_column, difference_column in comparison_columns:
        reconciliation[difference_column] = (
            reconciliation[calculated_column] - reconciliation[official_column]
        )

    statuses = []
    for _, row in reconciliation.iterrows():
        if row["_merge"] != "both":
            statuses.append("MISMATCH")
            continue
        if (
            not pd.isna(row["official_as_of"])
            and not pd.isna(row["computed_from_max_source_update"])
            and row["official_as_of"] < row["computed_from_max_source_update"]
        ):
            statuses.append("STALE")
            continue
        differences = [
            row[column]
            for _, _, _, column in comparison_columns
        ]
        statuses.append(
            "OK" if all(value == 0 for value in differences) else "MISMATCH"
        )

    reconciliation["status"] = statuses
    reconciliation["calculated_source"] = "calculated"
    reconciliation["official_source"] = "official"
    reconciliation["gold_loaded_at"] = _utc_timestamp(gold_loaded_at)
    reconciliation = reconciliation.drop(columns=["_merge"])
    reconciliation = _cast_integer_columns(
        reconciliation,
        [
            "season", "team_id", "calculated_played", "official_played",
            "played_diff", "calculated_points", "official_points",
            "points_diff", "calculated_goals_for", "official_goals_for",
            "goals_for_diff", "calculated_goals_against",
            "official_goals_against", "goals_against_diff",
        ],
    )
    reconciliation = _normalize_text_columns(
        reconciliation,
        [
            "competition_code", "calculated_source", "official_source",
            "official_snapshot_id", "status",
        ],
    )
    for column in (
        "official_as_of", "computed_from_max_source_update", "gold_loaded_at",
    ):
        reconciliation[column] = pd.to_datetime(
            reconciliation[column], utc=True, errors="raise"
        )
    return reconciliation[STANDINGS_RECONCILIATION_COLUMNS]


def _dq_detail(payload):
    return json.dumps(payload, sort_keys=True, default=str)


def _previous_consecutive_mismatch_runs(previous_results, run_id, check_name):
    if previous_results is None or previous_results.empty:
        return 0
    required = {"run_id", "check_name", "status"}
    _require_columns(previous_results, list(required), "dq_results")
    previous = previous_results.loc[
        previous_results["check_name"].eq(check_name)
        & previous_results["run_id"].ne(run_id)
    ]
    if previous.empty:
        return 0
    if "gold_loaded_at" in previous.columns:
        previous = previous.sort_values(
            "gold_loaded_at", ascending=False, kind="stable"
        )
    consecutive = 0
    for status in previous["status"].astype(str):
        if status not in {"WARN", "FAIL"}:
            break
        consecutive += 1
    return consecutive


def last_successful_ingestion(ingestion_runs, competitions, season):
    """Fecha de la última ingesta Bronze exitosa para el alcance configurado."""
    if ingestion_runs is None or ingestion_runs.empty:
        return None
    in_scope = (
        ingestion_runs["status"].eq("success")
        & ingestion_runs["season"].astype(str).eq(str(season))
        & ingestion_runs["competitions_json"].eq(json.dumps(sorted(competitions)))
    )
    completed = pd.to_datetime(
        ingestion_runs.loc[in_scope, "completed_at_utc"], utc=True, errors="raise"
    ).dropna()
    return None if completed.empty else completed.max()


def build_gold_dq_results(
    tables,
    source_frames,
    run_id,
    previous_results=None,
    checked_at_utc=None,
    freshness_warn_hours=14,
    freshness_fail_hours=26,
    volume_expectations=None,
    volume_check_severity="WARN",
    persist_mismatch_after_runs=2,
    last_ingestion_utc=None,
):
    checked_at = _utc_timestamp(checked_at_utc)
    run_id = str(run_id).strip()
    if not run_id:
        raise ValueError("run_id no puede estar vacio.")
    if freshness_warn_hours <= 0 or freshness_fail_hours <= freshness_warn_hours:
        raise ValueError("Los limites de frescura deben ser positivos y crecientes.")
    if volume_check_severity not in {"WARN", "FAIL"}:
        raise ValueError("volume_check_severity debe ser WARN o FAIL.")
    if persist_mismatch_after_runs < 2:
        raise ValueError("persist_mismatch_after_runs debe ser al menos 2.")

    records = []

    def add(check_name, severity, status, detail):
        records.append(
            {
                "run_id": run_id,
                "check_name": check_name,
                "severity": severity,
                "status": status,
                "detail": _dq_detail(detail),
                "gold_loaded_at": checked_at,
            }
        )

    def validate_check(check_name, validator):
        try:
            validator()
        except (ValueError, KeyError, AssertionError) as exc:
            add(check_name, "FAIL", "FAIL", {"error": str(exc)})
        else:
            add(check_name, "FAIL", "OK", {"result": "valid"})

    validate_check("gold_base_integrity", lambda: validate_gold_base(tables))
    validate_check(
        "team_season_stats_arithmetic",
        lambda: validate_team_season_stats_calc(
            tables["team_season_stats_calc"]
        ),
    )
    validate_check(
        "standings_official_integrity",
        lambda: validate_standings_official_snapshots(
            tables["standings_official_snapshots"]
        ),
    )
    validate_check(
        "top_scorers_official_integrity",
        lambda: validate_top_scorers_snapshots(
            tables["top_scorers_snapshots"]
        ),
    )

    expected_volumes = (
        {
            "PL": {"teams": 20, "league_matches": 380},
            "CL": {"teams": 36, "league_matches": 144},
        }
        if volume_expectations is None
        else volume_expectations
    )
    bridge = tables.get("bridge_team_competition", pd.DataFrame())
    facts = tables.get("fact_matches", pd.DataFrame())
    for competition_code, expectations in sorted(expected_volumes.items()):
        actual_teams = (
            int(
                bridge.loc[
                    bridge["competition_code"].eq(competition_code), "team_id"
                ].nunique()
            )
            if {"competition_code", "team_id"}.issubset(bridge.columns)
            else 0
        )
        actual_matches = (
            int(
                (
                    facts["competition_code"].eq(competition_code)
                    & facts["phase_scope"].eq("LEAGUE")
                ).sum()
            )
            if {"competition_code", "phase_scope"}.issubset(facts.columns)
            else 0
        )
        expected_teams = int(expectations["teams"])
        expected_matches = int(expectations["league_matches"])
        matches_expectation = {
            "teams": {"expected": expected_teams, "actual": actual_teams},
            "league_matches": {
                "expected": expected_matches,
                "actual": actual_matches,
            },
        }
        matches = (
            actual_teams == expected_teams
            and actual_matches == expected_matches
        )
        add(
            f"volume:{competition_code}",
            volume_check_severity,
            "OK" if matches else volume_check_severity,
            matches_expectation,
        )

    freshness_fields = {
        "teams": "ingested_at_utc",
        "matches": "ingested_at_utc",
        "standings": "last_seen_utc",
        "scorers": "last_seen_utc",
    }
    # En equipos y partidos, ingested_at_utc solo avanza si cambia el contenido.
    # Una ingesta exitosa sin novedades también confirma que están al día.
    last_ingestion = (
        None if last_ingestion_utc is None else _utc_timestamp(last_ingestion_utc)
    )
    for source_name, timestamp_column in freshness_fields.items():
        frame = source_frames.get(source_name)
        if frame is None or frame.empty or timestamp_column not in frame.columns:
            add(
                f"freshness_warn:{source_name}",
                "WARN",
                "FAIL",
                {"error": f"No hay {timestamp_column} para medir frescura."},
            )
            add(
                f"freshness_fail:{source_name}",
                "FAIL",
                "FAIL",
                {"error": f"No hay {timestamp_column} para medir frescura."},
            )
            continue
        source_times = pd.to_datetime(
            frame[timestamp_column], utc=True, errors="raise"
        ).dropna()
        if source_times.empty:
            age_hours = None
            latest_source_time = None
        else:
            latest_source_time = source_times.max()
            reference_time = latest_source_time
            if last_ingestion is not None and source_name in ("teams", "matches"):
                reference_time = max(latest_source_time, last_ingestion)
            age_hours = max(
                0.0,
                (checked_at - reference_time).total_seconds() / 3600,
            )
        detail = {
            "max_source_timestamp_utc": latest_source_time,
            "last_successful_ingestion_utc": last_ingestion,
            "age_hours": age_hours,
            "warn_after_hours": freshness_warn_hours,
            "fail_after_hours": freshness_fail_hours,
        }
        if age_hours is None:
            warn_status = "FAIL"
            fail_status = "FAIL"
        else:
            warn_status = "WARN" if age_hours > freshness_warn_hours else "OK"
            fail_status = "FAIL" if age_hours > freshness_fail_hours else "OK"
        add(f"freshness_warn:{source_name}", "WARN", warn_status, detail)
        add(f"freshness_fail:{source_name}", "FAIL", fail_status, detail)

    reconciliation = tables.get("standings_reconciliation", pd.DataFrame())
    if not reconciliation.empty:
        for row in reconciliation.itertuples(index=False):
            entity = (
                f"{row.competition_code}:{row.season}:{row.team_id}"
            )
            mismatch_check = f"standings_mismatch:{entity}"
            status = str(row.status)
            if status == "MISMATCH":
                previous_consecutive = _previous_consecutive_mismatch_runs(
                    previous_results, run_id, mismatch_check
                )
                consecutive = previous_consecutive + 1
                fails = consecutive >= persist_mismatch_after_runs
                add(
                    mismatch_check,
                    "FAIL" if fails else "WARN",
                    "FAIL" if fails else "WARN",
                    {
                        "status": status,
                        "consecutive_mismatch_runs": consecutive,
                        "played_diff": row.played_diff,
                        "points_diff": row.points_diff,
                        "goals_for_diff": row.goals_for_diff,
                        "goals_against_diff": row.goals_against_diff,
                    },
                )
                add(
                    f"standings_stale:{entity}",
                    "WARN",
                    "OK",
                    {"status": status},
                )
            elif status == "STALE":
                add(
                    mismatch_check,
                    "FAIL",
                    "OK",
                    {"status": status, "consecutive_mismatch_runs": 0},
                )
                add(
                    f"standings_stale:{entity}",
                    "WARN",
                    "WARN",
                    {"status": status},
                )
            else:
                add(
                    mismatch_check,
                    "FAIL",
                    "OK",
                    {"status": status, "consecutive_mismatch_runs": 0},
                )
                add(
                    f"standings_stale:{entity}",
                    "WARN",
                    "OK",
                    {"status": status},
                )

    frame = pd.DataFrame(records, columns=DQ_RESULTS_COLUMNS)
    frame = _normalize_text_columns(
        frame, ["run_id", "check_name", "severity", "status", "detail"]
    )
    frame["gold_loaded_at"] = pd.to_datetime(
        frame["gold_loaded_at"], utc=True, errors="raise"
    )
    _require_non_null(frame, ["run_id", "check_name"], "dq_results")
    _require_unique(frame, ["run_id", "check_name"], "dq_results")
    return frame[DQ_RESULTS_COLUMNS]


def build_gold_failure_dq_result(
    run_id, check_name, detail, gold_loaded_at=None
):
    frame = pd.DataFrame(
        [
            {
                "run_id": str(run_id).strip(),
                "check_name": check_name,
                "severity": "FAIL",
                "status": "FAIL",
                "detail": _dq_detail({"error": str(detail)}),
                "gold_loaded_at": _utc_timestamp(gold_loaded_at),
            }
        ],
        columns=DQ_RESULTS_COLUMNS,
    )
    frame = _normalize_text_columns(
        frame, ["run_id", "check_name", "severity", "status", "detail"]
    )
    frame["gold_loaded_at"] = pd.to_datetime(
        frame["gold_loaded_at"], utc=True, errors="raise"
    )
    _require_non_null(frame, ["run_id", "check_name"], "dq_results")
    return frame[DQ_RESULTS_COLUMNS]


def build_pipeline_freshness(
    source_frames,
    gold_metadata,
    run_id,
    previous_freshness=None,
    run_succeeded=True,
    checked_at_utc=None,
):
    checked_at = _utc_timestamp(checked_at_utc)
    run_id = str(run_id).strip()
    if not run_id:
        raise ValueError("run_id no puede estar vacio.")
    previous = {}
    if previous_freshness is not None and not previous_freshness.empty:
        _require_columns(
            previous_freshness,
            ["dataset", "last_successful_run_utc"],
            "pipeline_freshness",
        )
        previous = previous_freshness.set_index("dataset").to_dict(
            orient="index"
        )

    source_timestamp_columns = {
        "teams": "ingested_at_utc",
        "matches": "ingested_at_utc",
        "standings": "last_seen_utc",
        "scorers": "last_seen_utc",
    }
    rows = []
    for dataset, source_names in GOLD_FRESHNESS_SOURCES.items():
        if dataset not in gold_metadata:
            raise ValueError(f"Falta metadata Delta para {dataset}.")
        source_times = []
        for source_name in source_names:
            source_frame = source_frames.get(source_name)
            if (
                source_frame is None
                or source_frame.empty
                or source_timestamp_columns[source_name]
                not in source_frame.columns
            ):
                continue
            timestamps = pd.to_datetime(
                source_frame[source_timestamp_columns[source_name]],
                utc=True,
                errors="raise",
            ).dropna()
            if not timestamps.empty:
                source_times.append(timestamps.max())
        prior_success = previous.get(dataset, {}).get(
            "last_successful_run_utc"
        )
        rows.append(
            {
                "dataset": dataset,
                "run_id": run_id,
                "last_successful_run_utc": (
                    checked_at if run_succeeded else prior_success
                ),
                "source_max_ingested_at_utc": (
                    max(source_times) if source_times else pd.NaT
                ),
                "row_count": gold_metadata[dataset].get("row_count"),
                "delta_version": gold_metadata[dataset].get("delta_version"),
                "gold_loaded_at": checked_at,
            }
        )

    frame = pd.DataFrame(rows, columns=PIPELINE_FRESHNESS_COLUMNS)
    frame = _normalize_text_columns(frame, ["dataset", "run_id"])
    frame = _cast_integer_columns(frame, ["row_count", "delta_version"])
    for column in (
        "last_successful_run_utc", "source_max_ingested_at_utc",
        "gold_loaded_at",
    ):
        frame[column] = pd.to_datetime(frame[column], utc=True, errors="coerce")
    _require_non_null(frame, ["dataset", "run_id"], "pipeline_freshness")
    _require_unique(frame, ["dataset"], "pipeline_freshness")
    return frame[PIPELINE_FRESHNESS_COLUMNS]


def build_gold_base(
    teams_source,
    matches_source,
    competitions,
    season,
    competition_formats=None,
    stage_phase_map=None,
    mapping_version=STAGE_PHASE_MAPPING_VERSION,
    gold_loaded_at=None,
):
    competition_formats = competition_formats or COMPETITION_FORMATS
    stage_phase_map = stage_phase_map or STAGE_PHASE_MAP
    loaded_at = _utc_timestamp(gold_loaded_at)

    teams = _scope_source(teams_source, competitions, season, "teams_current")
    matches = _scope_source(matches_source, competitions, season, "matches_current")
    _require_columns(teams, TEAM_COLUMNS, "teams_current")
    _require_columns(matches, MATCH_COLUMNS, "matches_current")

    _require_non_null(
        teams, ["competition_code", "season", "team_id"], "teams_current"
    )
    _require_unique(
        teams, ["competition_code", "season", "team_id"], "teams_current"
    )
    _require_non_null(
        matches,
        [
            "competition_code", "season", "match_id", "utc_date", "status",
            "home_team_id", "away_team_id", "stage",
        ],
        "matches_current",
    )
    _require_unique(
        matches, ["competition_code", "season", "match_id"], "matches_current"
    )

    tables = {
        "dim_competitions": _build_dim_competitions(
            matches, competition_formats, loaded_at
        ),
        "dim_teams": _build_dim_teams(teams, loaded_at),
        "bridge_team_competition": teams[
            ["competition_code", "season", "team_id"]
        ].copy(),
        "ref_stage_phase": _build_ref_stage_phase(
            competitions, stage_phase_map, mapping_version, loaded_at
        ),
        "fact_matches": _build_fact_matches(matches, stage_phase_map, loaded_at),
    }
    tables["bridge_team_competition"]["gold_loaded_at"] = loaded_at
    tables["bridge_team_competition"] = tables["bridge_team_competition"][
        BRIDGE_TEAM_COMPETITION_COLUMNS
    ]
    tables["bridge_team_competition"] = _cast_integer_columns(
        tables["bridge_team_competition"], ["season", "team_id"]
    )
    validate_gold_base(tables)
    return tables


def build_gold_tables_from_silver(
    teams_source,
    matches_source,
    standings_source,
    scorers_source,
    competitions,
    season,
    competition_formats=None,
    stage_phase_map=None,
    mapping_version=STAGE_PHASE_MAPPING_VERSION,
    gold_loaded_at=None,
):
    loaded_at = _utc_timestamp(gold_loaded_at)
    tables = build_gold_base(
        teams_source,
        matches_source,
        competitions,
        season,
        competition_formats=competition_formats,
        stage_phase_map=stage_phase_map,
        mapping_version=mapping_version,
        gold_loaded_at=loaded_at,
    )
    tables["team_season_stats_calc"] = build_team_season_stats_calc(
        tables["fact_matches"],
        computed_at=loaded_at,
        gold_loaded_at=loaded_at,
    )
    tables.update(
        build_gold_official_tables(
            standings_source,
            scorers_source,
            competitions,
            season,
            gold_loaded_at=loaded_at,
        )
    )
    tables["standings_reconciliation"] = build_standings_reconciliation(
        tables["team_season_stats_calc"],
        tables["standings_official_latest"],
        tables["fact_matches"],
        gold_loaded_at=loaded_at,
    )
    return tables

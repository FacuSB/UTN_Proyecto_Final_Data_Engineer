import json

import pandas as pd
import pyarrow as pa


TEAM_COLUMNS = [
    "competition_code", "season", "team_id", "name", "short_name", "tla",
    "founded", "address", "venue", "club_colors", "website", "crest",
    "area_id", "area_code", "area_name", "coach_id", "coach_name",
    "coach_nationality", "coach_date_of_birth", "last_updated",
    "ingested_at_utc", "payload_sha256",
]

MATCH_COLUMNS = [
    "competition_code", "season", "match_id", "utc_date", "status",
    "matchday", "stage", "group_name", "venue", "area_id", "area_code",
    "area_name", "competition_id", "competition_name", "competition_type",
    "season_id", "season_start_date", "season_end_date", "home_team_id",
    "home_team_name", "home_team_short_name", "home_team_tla",
    "away_team_id", "away_team_name", "away_team_short_name", "away_team_tla",
    "score_winner", "score_duration", "score_full_time_home",
    "score_full_time_away", "score_half_time_home", "score_half_time_away",
    "last_updated", "ingested_at_utc", "payload_sha256",
]


def filter_and_deduplicate(source_df, competitions, season):
    if source_df.empty:
        return source_df.copy(), {
            "rows_read": 0,
            "rows_out_of_scope": 0,
            "duplicate_rows_removed": 0,
        }

    scoped_df = source_df.copy()
    scoped_df["competition_code"] = (
        scoped_df["competition_code"].astype("string").str.strip().str.upper()
    )
    season_values = pd.to_numeric(scoped_df["season"], errors="coerce")
    scope_mask = (
        scoped_df["competition_code"].isin(competitions)
        & season_values.eq(season)
    ).fillna(False)
    rows_read = len(scoped_df)
    rows_out_of_scope = int((~scope_mask).sum())
    scoped_df = scoped_df.loc[scope_mask].copy()
    if scoped_df.empty:
        return scoped_df, {
            "rows_read": rows_read,
            "rows_out_of_scope": rows_out_of_scope,
            "duplicate_rows_removed": 0,
        }

    scoped_df["season"] = season_values.loc[scope_mask].astype("int64")
    required_columns = [
        "entity_id",
        "payload_sha256",
        "ingested_at_utc",
        "raw_json",
    ]
    for column in required_columns:
        values = scoped_df[column].astype("string").str.strip()
        invalid = scoped_df[column].isna() | values.eq("")
        if invalid.any():
            raise ValueError(
                f"Bronze contiene {int(invalid.sum())} filas sin {column}. "
                "Se detiene la carga para no descartar datos silenciosamente."
            )

    keys = ["competition_code", "season", "entity_id"]
    duplicate_rows_removed = int(
        scoped_df.duplicated(subset=keys, keep="last").sum()
    )
    scoped_df["_ingested_sort"] = pd.to_datetime(
        scoped_df["ingested_at_utc"], utc=True, errors="raise"
    )
    scoped_df = scoped_df.sort_values(
        [*keys, "_ingested_sort"],
        kind="stable",
    ).drop_duplicates(subset=keys, keep="last").drop(columns=["_ingested_sort"])
    return scoped_df, {
        "rows_read": rows_read,
        "rows_out_of_scope": rows_out_of_scope,
        "duplicate_rows_removed": duplicate_rows_removed,
    }


def object_value(value, field_name):
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise TypeError(f"{field_name} debe ser un objeto JSON.")
    return value


def clean_text(value):
    if value is None or value is pd.NA or pd.isna(value):
        return None
    text = str(value).strip()
    return text or None


def integer_value(value, field_name):
    if value is None or value is pd.NA or pd.isna(value) or value == "":
        return None
    if isinstance(value, bool):
        raise TypeError(f"{field_name} no puede ser booleano.")
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Valor entero inválido en {field_name}: {value!r}.") from exc


def timestamp_value(value, field_name):
    if clean_text(value) is None:
        return None
    try:
        timestamp = pd.Timestamp(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Fecha inválida en {field_name}: {value!r}.") from exc
    if timestamp.tzinfo is None:
        return timestamp.tz_localize("UTC")
    return timestamp.tz_convert("UTC")


def date_value(value, field_name):
    timestamp = timestamp_value(value, field_name)
    return None if timestamp is None else timestamp.date()


def parse_payload(row, source_name):
    try:
        payload = json.loads(row["raw_json"])
    except json.JSONDecodeError as exc:
        raise ValueError(
            f"raw_json inválido en {source_name}, entity_id={row['entity_id']}."
        ) from exc
    if not isinstance(payload, dict):
        raise TypeError(
            f"raw_json debe contener un objeto en {source_name}, "
            f"entity_id={row['entity_id']}."
        )
    return payload


def normalized_base(row, payload, source_name):
    source_id = integer_value(row["entity_id"], f"{source_name}.entity_id")
    payload_id = integer_value(payload.get("id"), f"{source_name}.raw_json.id")
    if source_id != payload_id:
        raise ValueError(
            f"entity_id no coincide con raw_json.id en {source_name}: "
            f"{source_id!r} != {payload_id!r}."
        )
    last_updated = clean_text(payload.get("lastUpdated")) or clean_text(
        row.get("last_updated")
    )
    return {
        "competition_code": row["competition_code"],
        "season": row["season"],
        "last_updated": timestamp_value(last_updated, f"{source_name}.last_updated"),
        "ingested_at_utc": timestamp_value(
            row["ingested_at_utc"], f"{source_name}.ingested_at_utc"
        ),
        "payload_sha256": clean_text(row["payload_sha256"]),
    }, payload_id


def cast_silver_frame(frame, source_name):
    integer_columns = {
        "teams": ["season", "team_id", "founded", "area_id", "coach_id"],
        "matches": [
            "season", "match_id", "matchday", "area_id", "competition_id",
            "season_id", "home_team_id", "away_team_id",
            "score_full_time_home", "score_full_time_away",
            "score_half_time_home", "score_half_time_away",
        ],
    }[source_name]
    small_integer_columns = {
        "teams": ["season", "founded"],
        "matches": [
            "season", "matchday", "score_full_time_home", "score_full_time_away",
            "score_half_time_home", "score_half_time_away",
        ],
    }[source_name]
    string_columns = [
        column
        for column in frame.columns
        if column not in integer_columns
        and column not in {
            "last_updated", "ingested_at_utc", "coach_date_of_birth",
            "season_start_date", "season_end_date", "utc_date",
        }
    ]
    for column in integer_columns:
        frame[column] = pd.to_numeric(frame[column], errors="raise").astype(
            "Int16" if column in small_integer_columns else "Int64"
        )
    for column in string_columns:
        frame[column] = frame[column].astype("string[pyarrow]")
    for column in ("last_updated", "ingested_at_utc", "utc_date"):
        if column in frame.columns:
            frame[column] = pd.to_datetime(frame[column], utc=True, errors="raise")
    if "coach_date_of_birth" in frame.columns:
        frame["coach_date_of_birth"] = pd.to_datetime(
            frame["coach_date_of_birth"], errors="raise"
        ).dt.date
    for column in ("season_start_date", "season_end_date"):
        if column in frame.columns:
            frame[column] = pd.to_datetime(frame[column], errors="raise").dt.date

    required_by_source = {
        "teams": ["competition_code", "season", "team_id", "name"],
        "matches": [
            "competition_code", "season", "match_id", "utc_date", "status",
            "home_team_id", "away_team_id",
        ],
    }
    required = required_by_source[source_name]
    invalid = frame[required].isna().any(axis=1)
    if invalid.any():
        raise ValueError(
            f"{int(invalid.sum())} filas de {source_name} no tienen todos los "
            "campos obligatorios. Se detiene la carga sin descartarlas."
        )
    return frame


def transform_teams(source_df):
    records = []
    for row in source_df.to_dict("records"):
        payload = parse_payload(row, "teams")
        base, team_id = normalized_base(row, payload, "teams")
        area = object_value(payload.get("area"), "team.area")
        coach = object_value(payload.get("coach"), "team.coach")
        coach_name = clean_text(coach.get("name"))
        if coach_name is None:
            coach_name = " ".join(
                part
                for part in (
                    clean_text(coach.get("firstName")),
                    clean_text(coach.get("lastName")),
                )
                if part
            ) or None
        records.append(
            {
                **base,
                "team_id": team_id,
                "name": clean_text(payload.get("name")),
                "short_name": clean_text(payload.get("shortName")),
                "tla": clean_text(payload.get("tla")),
                "founded": integer_value(payload.get("founded"), "team.founded"),
                "address": clean_text(payload.get("address")),
                "venue": clean_text(payload.get("venue")),
                "club_colors": clean_text(payload.get("clubColors")),
                "website": clean_text(payload.get("website")),
                "crest": clean_text(payload.get("crest")),
                "area_id": integer_value(area.get("id"), "team.area.id"),
                "area_code": clean_text(area.get("code")),
                "area_name": clean_text(area.get("name")),
                "coach_id": integer_value(coach.get("id"), "team.coach.id"),
                "coach_name": coach_name,
                "coach_nationality": clean_text(coach.get("nationality")),
                "coach_date_of_birth": date_value(
                    coach.get("dateOfBirth"), "team.coach.dateOfBirth"
                ),
            }
        )
    return cast_silver_frame(pd.DataFrame(records, columns=TEAM_COLUMNS), "teams")


def transform_matches(source_df):
    records = []
    for row in source_df.to_dict("records"):
        payload = parse_payload(row, "matches")
        base, match_id = normalized_base(row, payload, "matches")
        area = object_value(payload.get("area"), "match.area")
        competition = object_value(payload.get("competition"), "match.competition")
        season = object_value(payload.get("season"), "match.season")
        home_team = object_value(payload.get("homeTeam"), "match.homeTeam")
        away_team = object_value(payload.get("awayTeam"), "match.awayTeam")
        score = object_value(payload.get("score"), "match.score")
        full_time = object_value(score.get("fullTime"), "match.score.fullTime")
        half_time = object_value(score.get("halfTime"), "match.score.halfTime")
        records.append(
            {
                **base,
                "match_id": match_id,
                "utc_date": timestamp_value(payload.get("utcDate"), "match.utcDate"),
                "status": clean_text(payload.get("status")),
                "matchday": integer_value(payload.get("matchday"), "match.matchday"),
                "stage": clean_text(payload.get("stage")),
                "group_name": clean_text(payload.get("group")),
                "venue": clean_text(payload.get("venue")),
                "area_id": integer_value(area.get("id"), "match.area.id"),
                "area_code": clean_text(area.get("code")),
                "area_name": clean_text(area.get("name")),
                "competition_id": integer_value(
                    competition.get("id"), "match.competition.id"
                ),
                "competition_name": clean_text(competition.get("name")),
                "competition_type": clean_text(competition.get("type")),
                "season_id": integer_value(season.get("id"), "match.season.id"),
                "season_start_date": date_value(
                    season.get("startDate"), "match.season.startDate"
                ),
                "season_end_date": date_value(
                    season.get("endDate"), "match.season.endDate"
                ),
                "home_team_id": integer_value(
                    home_team.get("id"), "match.homeTeam.id"
                ),
                "home_team_name": clean_text(home_team.get("name")),
                "home_team_short_name": clean_text(home_team.get("shortName")),
                "home_team_tla": clean_text(home_team.get("tla")),
                "away_team_id": integer_value(
                    away_team.get("id"), "match.awayTeam.id"
                ),
                "away_team_name": clean_text(away_team.get("name")),
                "away_team_short_name": clean_text(away_team.get("shortName")),
                "away_team_tla": clean_text(away_team.get("tla")),
                "score_winner": clean_text(score.get("winner")),
                "score_duration": clean_text(score.get("duration")),
                "score_full_time_home": integer_value(
                    full_time.get("home"), "match.score.fullTime.home"
                ),
                "score_full_time_away": integer_value(
                    full_time.get("away"), "match.score.fullTime.away"
                ),
                "score_half_time_home": integer_value(
                    half_time.get("home"), "match.score.halfTime.home"
                ),
                "score_half_time_away": integer_value(
                    half_time.get("away"), "match.score.halfTime.away"
                ),
            }
        )
    return cast_silver_frame(pd.DataFrame(records, columns=MATCH_COLUMNS), "matches")


def transform_source(source_name, source_df, competitions, season):
    scoped_df, filter_stats = filter_and_deduplicate(
        source_df, competitions, season
    )
    if source_name == "teams":
        silver_df = transform_teams(scoped_df)
    elif source_name == "matches":
        silver_df = transform_matches(scoped_df)
    else:
        raise ValueError(f"Fuente Silver no soportada: {source_name}.")
    return silver_df, filter_stats


def memory_size_bytes(frame):
    return int(frame.memory_usage(index=True, deep=True).sum())


def dataframe_to_arrow(frame):
    arrow_table = pa.Table.from_pandas(frame, preserve_index=False)
    for index, field in enumerate(arrow_table.schema):
        if pa.types.is_large_string(field.type):
            arrow_table = arrow_table.set_column(
                index,
                field.name,
                arrow_table.column(index).cast(pa.string()),
            )
    return arrow_table


def active_file_size_bytes(table):
    return sum(
        size or 0
        for size in table.get_add_actions().column("size_bytes").to_pylist()
    )


def next_watermark(source_df, previous=None):
    if source_df.empty:
        return previous
    timestamps = pd.to_datetime(
        source_df["ingested_at_utc"], utc=True, errors="raise"
    )
    newest = timestamps.max()
    if previous is not None and pd.Timestamp(previous) > newest:
        return pd.Timestamp(previous).isoformat()
    return newest.isoformat()

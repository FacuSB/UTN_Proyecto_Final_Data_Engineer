import hashlib
import json

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake


STANDINGS_SNAPSHOT_COLUMNS = [
    "competition_code", "season", "snapshot_id", "run_id",
    "requested_at_utc", "standing_type", "stage", "group_name",
    "group_key", "team_id", "team_name", "team_short_name", "team_tla",
    "crest_url", "position", "played", "won", "draw", "lost", "points",
    "goals_for", "goals_against", "goal_difference", "form",
    "source_matchday", "source", "first_seen_utc", "last_seen_utc",
    "content_sha256",
]

SCORERS_SNAPSHOT_COLUMNS = [
    "competition_code", "season", "snapshot_id", "run_id",
    "requested_at_utc", "rank_in_source", "player_id", "player_name",
    "nationality", "position", "team_id", "team_name", "crest_url",
    "played_matches", "goals", "assists", "penalties", "limit_requested",
    "source", "first_seen_utc", "last_seen_utc", "content_sha256",
]

_API_RESPONSE_COLUMNS = [
    "competition_code", "season", "resource", "run_id",
    "requested_at_utc", "http_status", "request_params_json", "raw_payload",
]


def _is_missing(value):
    if value is None or value is pd.NA:
        return True
    missing = pd.isna(value)
    return bool(missing)


def _text(value, field_name, required=False):
    if _is_missing(value):
        if required:
            raise ValueError(f"{field_name} no puede ser nulo.")
        return None
    result = str(value).strip()
    if not result:
        if required:
            raise ValueError(f"{field_name} no puede estar vacio.")
        return None
    return result


def _integer(value, field_name, required=False):
    if _is_missing(value) or value == "":
        if required:
            raise ValueError(f"{field_name} no puede ser nulo.")
        return None
    if isinstance(value, bool):
        raise TypeError(f"{field_name} no puede ser booleano.")
    try:
        result = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError(f"Valor entero invalido en {field_name}: {value!r}.") from exc
    if not isinstance(value, str) and value != result:
        raise ValueError(f"Valor entero invalido en {field_name}: {value!r}.")
    return result


def _timestamp(value, field_name):
    if _is_missing(value):
        raise ValueError(f"{field_name} no puede ser nulo.")
    try:
        result = pd.to_datetime(value, utc=True, errors="raise")
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Fecha invalida en {field_name}: {value!r}.") from exc
    if pd.isna(result):
        raise ValueError(f"Fecha invalida en {field_name}: {value!r}.")
    return pd.Timestamp(result)


def _object(value, field_name):
    if not isinstance(value, dict):
        raise TypeError(f"{field_name} debe ser un objeto JSON.")
    return value


def _parse_payload(value, field_name):
    raw_payload = _text(value, f"{field_name}.raw_payload", required=True)
    try:
        payload = json.loads(raw_payload)
    except json.JSONDecodeError as exc:
        raise ValueError(f"raw_payload invalido en {field_name}.") from exc
    if not isinstance(payload, dict):
        raise TypeError(f"raw_payload debe contener un objeto JSON en {field_name}.")
    return payload


def _parse_params(value, field_name):
    if _is_missing(value) or value == "":
        return {}
    try:
        params = json.loads(value)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ValueError(f"request_params_json invalido en {field_name}.") from exc
    if not isinstance(params, dict):
        raise TypeError(f"request_params_json debe contener un objeto en {field_name}.")
    return params


def _digest(value):
    serialized = json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _snapshot_id(resource, competition_code, season, content_sha256):
    return _digest(
        {
            "resource": resource,
            "competition_code": competition_code,
            "season": season,
            "content_sha256": content_sha256,
        }
    )


def scope_api_responses(source_df, resource, competitions, season):
    missing_columns = sorted(set(_API_RESPONSE_COLUMNS) - set(source_df.columns))
    if missing_columns:
        raise ValueError(
            "api_responses no contiene columnas requeridas: "
            + ", ".join(missing_columns)
        )
    competition_scope = {
        str(code).strip().upper() for code in competitions if str(code).strip()
    }
    competition_codes = (
        source_df["competition_code"].astype("string").str.strip().str.upper()
    )
    seasons = pd.to_numeric(source_df["season"], errors="raise")
    resources = source_df["resource"].astype("string").str.strip()
    mask = (
        resources.eq(resource)
        & competition_codes.isin(competition_scope)
        & seasons.eq(int(season))
    ).fillna(False)
    return source_df.loc[mask].copy()


def next_response_watermark(source_df, previous=None):
    if source_df.empty:
        return previous
    timestamps = pd.to_datetime(
        source_df["requested_at_utc"], utc=True, errors="raise"
    )
    newest = timestamps.max()
    if previous is not None:
        previous_timestamp = pd.Timestamp(previous)
        if previous_timestamp.tzinfo is None:
            previous_timestamp = previous_timestamp.tz_localize("UTC")
        if previous_timestamp > newest:
            newest = previous_timestamp
    return newest.isoformat()


def _scoped_responses(source_df, resource, competitions, season):
    scoped_df = scope_api_responses(source_df, resource, competitions, season)
    for row in scoped_df.to_dict("records"):
        competition_code = _text(
            row["competition_code"], "competition_code", required=True
        ).upper()
        row_season = _integer(row["season"], "season", required=True)
        run_id = _text(row["run_id"], "run_id", required=True)
        requested_at = _timestamp(row["requested_at_utc"], "requested_at_utc")
        status = _integer(row["http_status"], "http_status", required=True)
        if not 200 <= status < 300:
            raise ValueError(
                f"api_responses contiene HTTP {status} para {resource}, "
                f"{competition_code}, run_id={run_id}."
            )
        yield {
            "competition_code": competition_code,
            "season": row_season,
            "run_id": run_id,
            "requested_at_utc": requested_at,
            "request_params": _parse_params(
                row["request_params_json"], f"{resource}, run_id={run_id}"
            ),
            "payload": _parse_payload(
                row["raw_payload"], f"{resource}, run_id={run_id}"
            ),
        }


def _cast_frame(frame, columns, integer_columns):
    if frame.empty:
        frame = pd.DataFrame(columns=columns)
    for column in columns:
        if column in integer_columns:
            frame[column] = pd.to_numeric(frame[column], errors="raise").astype(
                "Int64"
            )
        elif column in {"requested_at_utc", "first_seen_utc", "last_seen_utc"}:
            frame[column] = pd.to_datetime(
                frame[column], utc=True, errors="raise"
            )
        else:
            frame[column] = frame[column].astype("string[pyarrow]")
    return frame[columns]


def _deduplicate_snapshot_rows(records, columns, keys, integer_columns):
    if not records:
        return _cast_frame(pd.DataFrame(columns=columns), columns, integer_columns)

    frame = pd.DataFrame(records, columns=columns)
    frame = frame.sort_values("first_seen_utc", kind="stable")
    first_rows = frame.drop_duplicates(subset=keys, keep="first").copy()
    last_seen = (
        frame.groupby(keys, as_index=False, dropna=False)["last_seen_utc"]
        .max()
        .rename(columns={"last_seen_utc": "_latest_seen"})
    )
    first_rows = first_rows.drop(columns=["last_seen_utc"]).merge(
        last_seen, on=keys, how="left", validate="one_to_one"
    )
    first_rows = first_rows.rename(columns={"_latest_seen": "last_seen_utc"})
    return _cast_frame(first_rows, columns, integer_columns)


def merge_snapshot_delta(uri, frame, key_columns, storage_options=None):
    if frame.empty:
        return {"status": "sin filas nuevas para escribir"}
    if frame.duplicated(subset=key_columns).any():
        raise ValueError("El lote contiene claves duplicadas de snapshot.")

    source = pa.Table.from_pandas(frame, preserve_index=False)
    if not DeltaTable.is_deltatable(uri, storage_options=storage_options):
        write_deltalake(uri, source, mode="append", storage_options=storage_options)
        return {"status": "tabla creada", "filas": len(frame)}

    predicate = " AND ".join(
        f"t.{column} = s.{column}" for column in key_columns
    )
    return (
        DeltaTable(uri, storage_options=storage_options)
        .merge(
            source=source,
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


def transform_standings_snapshots(source_df, competitions, season):
    records = []
    for response in _scoped_responses(
        source_df, "standings", competitions, int(season)
    ):
        payload = response["payload"]
        standings = payload.get("standings")
        if not isinstance(standings, list) or not standings:
            raise ValueError(
                f"standings vacio o invalido para "
                f"{response['competition_code']}, run_id={response['run_id']}."
            )

        payload_filters = payload.get("filters") or {}
        if not isinstance(payload_filters, dict):
            raise TypeError("standings.filters debe ser un objeto JSON.")
        source_matchday = _integer(
            payload_filters.get("matchday", response["request_params"].get("matchday")),
            "standings.filters.matchday",
        )

        normalized_rows = []
        seen_keys = set()
        for standing in standings:
            standing = _object(standing, "standings[]")
            standing_type = _text(
                standing.get("type"), "standings[].type", required=True
            ).upper()
            if standing_type not in {"TOTAL", "HOME", "AWAY"}:
                raise ValueError(f"Tipo de tabla standings no soportado: {standing_type}.")
            stage = _text(standing.get("stage"), "standings[].stage", required=True)
            group_name = _text(standing.get("group"), "standings[].group")
            group_key = group_name or "NA"
            table = standing.get("table")
            if not isinstance(table, list) or not table:
                raise ValueError(
                    f"Tabla {standing_type} vacia o invalida en standings."
                )
            for entry in table:
                entry = _object(entry, "standings[].table[]")
                team = _object(entry.get("team"), "standings[].table[].team")
                row = {
                    "standing_type": standing_type,
                    "stage": stage,
                    "group_name": group_name,
                    "group_key": group_key,
                    "team_id": _integer(
                        team.get("id"), "standings[].table[].team.id", required=True
                    ),
                    "team_name": _text(team.get("name"), "team.name"),
                    "team_short_name": _text(team.get("shortName"), "team.shortName"),
                    "team_tla": _text(team.get("tla"), "team.tla"),
                    "crest_url": _text(
                        team.get("crest") or team.get("crestUrl"), "team.crest"
                    ),
                    "position": _integer(
                        entry.get("position"), "standings[].table[].position",
                        required=True,
                    ),
                    "played": _integer(
                        entry.get("playedGames"), "standings[].table[].playedGames",
                        required=True,
                    ),
                    "won": _integer(
                        entry.get("won"), "standings[].table[].won", required=True
                    ),
                    "draw": _integer(
                        entry.get("draw"), "standings[].table[].draw", required=True
                    ),
                    "lost": _integer(
                        entry.get("lost"), "standings[].table[].lost", required=True
                    ),
                    "points": _integer(
                        entry.get("points"), "standings[].table[].points",
                        required=True,
                    ),
                    "goals_for": _integer(
                        entry.get("goalsFor"), "standings[].table[].goalsFor",
                        required=True,
                    ),
                    "goals_against": _integer(
                        entry.get("goalsAgainst"),
                        "standings[].table[].goalsAgainst",
                        required=True,
                    ),
                    "goal_difference": _integer(
                        entry.get("goalDifference"),
                        "standings[].table[].goalDifference",
                        required=True,
                    ),
                    "form": _text(entry.get("form"), "standings[].table[].form"),
                    "source_matchday": source_matchday,
                }
                key = (
                    row["standing_type"], row["stage"], row["group_key"],
                    row["team_id"],
                )
                if key in seen_keys:
                    raise ValueError(
                        f"Equipo duplicado en standings: {response['run_id']}, {key}."
                    )
                seen_keys.add(key)
                normalized_rows.append(row)

        normalized_rows.sort(
            key=lambda row: (
                row["standing_type"], row["stage"], row["group_key"],
                row["position"], row["team_id"],
            )
        )
        content_sha256 = _digest(normalized_rows)
        snapshot_id = _snapshot_id(
            "standings",
            response["competition_code"],
            response["season"],
            content_sha256,
        )
        for row in normalized_rows:
            records.append(
                {
                    "competition_code": response["competition_code"],
                    "season": response["season"],
                    "snapshot_id": snapshot_id,
                    "run_id": response["run_id"],
                    "requested_at_utc": response["requested_at_utc"],
                    **row,
                    "source": "official",
                    "first_seen_utc": response["requested_at_utc"],
                    "last_seen_utc": response["requested_at_utc"],
                    "content_sha256": content_sha256,
                }
            )

    keys = [
        "competition_code", "season", "snapshot_id", "standing_type",
        "stage", "group_key", "team_id",
    ]
    return _deduplicate_snapshot_rows(
        records,
        STANDINGS_SNAPSHOT_COLUMNS,
        keys,
        {
            "season", "team_id", "position", "played", "won", "draw", "lost",
            "points", "goals_for", "goals_against", "goal_difference",
            "source_matchday",
        },
    )


def transform_scorers_snapshots(source_df, competitions, season):
    records = []
    for response in _scoped_responses(
        source_df, "scorers", competitions, int(season)
    ):
        scorers = response["payload"].get("scorers")
        if not isinstance(scorers, list) or not scorers:
            raise ValueError(
                f"scorers vacio o invalido para "
                f"{response['competition_code']}, run_id={response['run_id']}."
            )
        limit_requested = _integer(
            response["request_params"].get("limit"),
            "scorers.request_params.limit",
        )
        normalized_rows = []
        seen_player_ids = set()
        for rank, scorer in enumerate(scorers, start=1):
            scorer = _object(scorer, "scorers[]")
            player = _object(scorer.get("player"), "scorers[].player")
            team = _object(scorer.get("team"), "scorers[].team")
            player_id = _integer(
                player.get("id"), "scorers[].player.id", required=True
            )
            if player_id in seen_player_ids:
                raise ValueError(
                    f"Jugador duplicado en scorers: {response['run_id']}, "
                    f"player_id={player_id}."
                )
            seen_player_ids.add(player_id)
            normalized_rows.append(
                {
                    "rank_in_source": rank,
                    "player_id": player_id,
                    "player_name": _text(player.get("name"), "player.name"),
                    "nationality": _text(player.get("nationality"), "player.nationality"),
                    "position": _text(player.get("position"), "player.position"),
                    "team_id": _integer(
                        team.get("id"), "scorers[].team.id", required=True
                    ),
                    "team_name": _text(team.get("name"), "team.name"),
                    "crest_url": _text(
                        team.get("crest") or team.get("crestUrl"), "team.crest"
                    ),
                    "played_matches": _integer(
                        scorer.get("playedMatches"), "scorers[].playedMatches"
                    ),
                    "goals": _integer(
                        scorer.get("goals"), "scorers[].goals", required=True
                    ),
                    "assists": _integer(scorer.get("assists"), "scorers[].assists"),
                    "penalties": _integer(
                        scorer.get("penalties"), "scorers[].penalties"
                    ),
                    "limit_requested": limit_requested,
                }
            )

        content_sha256 = _digest(normalized_rows)
        snapshot_id = _snapshot_id(
            "scorers",
            response["competition_code"],
            response["season"],
            content_sha256,
        )
        for row in normalized_rows:
            records.append(
                {
                    "competition_code": response["competition_code"],
                    "season": response["season"],
                    "snapshot_id": snapshot_id,
                    "run_id": response["run_id"],
                    "requested_at_utc": response["requested_at_utc"],
                    **row,
                    "source": "official",
                    "first_seen_utc": response["requested_at_utc"],
                    "last_seen_utc": response["requested_at_utc"],
                    "content_sha256": content_sha256,
                }
            )

    keys = ["competition_code", "season", "snapshot_id", "player_id"]
    return _deduplicate_snapshot_rows(
        records,
        SCORERS_SNAPSHOT_COLUMNS,
        keys,
        {
            "season", "rank_in_source", "player_id", "team_id",
            "played_matches", "goals", "assists", "penalties",
            "limit_requested",
        },
    )

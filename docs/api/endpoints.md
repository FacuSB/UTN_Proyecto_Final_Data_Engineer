# Endpoints

Referencia de cada endpoint. Las convenciones y los errores comunes están en [README.md](README.md); el detalle de los campos, en [modelos.md](modelos.md).

> Los ejemplos de respuesta son datos reales de Gold, leídos el 16/12/2026. `// ...` marca elementos omitidos.

Todas las rutas llevan el prefijo `/v1` y piden el token descripto en [Autenticación](README.md#autenticación); los ejemplos lo omiten para que sean más cortos. Todos los parámetros de consulta son opcionales. `season` (entero) está disponible en todos los endpoints salvo `/meta/freshness` y `/health`.

## GET /competitions

Competiciones de una temporada, ordenadas por código.

```bash
curl "http://localhost:8000/v1/competitions"
```

```json
{
  "source": "gold",
  "data_as_of": "2026-12-16T17:34:03.393234Z",
  "items": [
    {
      "competition_code": "CL",
      "season": 2026,
      "competition_id": 2001,
      "competition_name": "UEFA Champions League",
      "competition_type": "CUP",
      "season_id": 2557,
      "season_start_date": "2026-09-08",
      "season_end_date": "2027-01-27",
      "area_code": "EUR",
      "area_name": "Europe",
      "format": "LEAGUE_PHASE_36"
    },
    {
      "competition_code": "PL",
      "season": 2026,
      "competition_id": 2021,
      "competition_name": "Premier League",
      "competition_type": "LEAGUE",
      "season_id": 2502,
      "season_start_date": "2026-08-21",
      "season_end_date": "2027-05-30",
      "area_code": "ENG",
      "area_name": "England",
      "format": "REGULAR_SEASON"
    }
  ]
}
```

## GET /teams

Equipos que participan en la temporada, ordenados por nombre. Un equipo que juega dos competiciones aparece una sola vez.

| Parámetro | Tipo | Descripción |
| --- | --- | --- |
| `competition_code` | texto | Solo los equipos de esa competición |
| `season` | entero | Temporada |

Al filtrar, `competition_codes` contiene solo la competición pedida. Para ver todas las que juega un equipo, usar `/teams/{team_id}` o no filtrar.

La respuesta es una lista `items` de equipos con los mismos campos que el ejemplo siguiente.

## GET /teams/{team_id}

Un equipo. Responde `404` si no existe o si no participa en la temporada consultada.

```bash
curl "http://localhost:8000/v1/teams/57"
```

```json
{
  "source": "gold",
  "data_as_of": "2026-12-16T17:34:03.393234Z",
  "team": {
    "team_id": 57,
    "name": "Arsenal FC",
    "short_name": "Arsenal",
    "tla": "ARS",
    "founded": 1886,
    "address": "75 Drayton Park London N5 1BU",
    "venue": "Emirates Stadium",
    "club_colors": "Red / White",
    "website": "http://www.arsenal.com",
    "crest_url": "https://crests.football-data.org/57.png",
    "area_id": 2072,
    "area_code": "ENG",
    "area_name": "England",
    "coach_id": 179744,
    "coach_name": "Mikel Arteta",
    "coach_nationality": "Spain",
    "coach_date_of_birth": "1982-03-26",
    "last_updated": "2022-02-10T19:48:56Z",
    "competition_codes": [
      "CL",
      "PL"
    ]
  }
}
```

## GET /matches

Partidos ordenados por fecha e ID.

| Parámetro | Tipo | Descripción |
| --- | --- | --- |
| `competition_code` | texto | Competición |
| `season` | entero | Temporada |
| `status` | texto | Estado del partido. Hoy hay `FINISHED` (terminado) y `TIMED` (con horario confirmado) |
| `date_from` | fecha y hora | Desde, inclusive |
| `date_to` | fecha y hora | Hasta, inclusive |

Los partidos del 14 de diciembre de 2026 (UTC):

```bash
curl "http://localhost:8000/v1/matches?date_from=2026-12-14T00:00:00Z&date_to=2026-12-14T23:59:59Z"
```

La respuesta es una lista `items` de partidos con los mismos campos que el ejemplo siguiente. No existe un filtro por equipo; hay que filtrar en el cliente por `home_team_id` y `away_team_id`.

## GET /matches/{match_id}

Un partido. Responde `404` si no existe en la temporada consultada.

```bash
curl "http://localhost:8000/v1/matches/560684"
```

```json
{
  "source": "gold",
  "data_as_of": "2026-12-16T17:34:03.393234Z",
  "match": {
    "competition_code": "PL",
    "season": 2026,
    "match_id": 560684,
    "utc_date": "2026-12-14T20:00:00Z",
    "status": "FINISHED",
    "matchday": 15,
    "stage": "REGULAR_SEASON",
    "group_name": null,
    "venue": null,
    "area_code": "ENG",
    "area_name": "England",
    "competition_id": 2021,
    "competition_name": "Premier League",
    "competition_type": "LEAGUE",
    "season_start_date": "2026-08-21",
    "season_end_date": "2027-05-30",
    "home_team_id": 322,
    "home_team_name": "Hull City AFC",
    "home_team_short_name": "Hull City",
    "home_team_tla": "HUL",
    "away_team_id": 73,
    "away_team_name": "Tottenham Hotspur FC",
    "away_team_short_name": "Tottenham",
    "away_team_tla": "TOT",
    "score_winner": "HOME_TEAM",
    "score_duration": "REGULAR",
    "score_full_time_home": 2,
    "score_full_time_away": 0,
    "score_half_time_home": 2,
    "score_half_time_away": 0,
    "phase_scope": "LEAGUE",
    "result_1x2": "HOME_WIN",
    "is_finished": true
  }
}
```

En un partido no jugado, `score_*` y `result_1x2` son `null` (salvo `score_duration`) e `is_finished` es `false`.

## GET /competitions/{code}/team-stats

Estadísticas que el pipeline calcula a partir de los partidos. Hay una fila por equipo, fase (`phase_scope`) y condición (`venue_scope`): `TOTAL`, `HOME` (local) y `AWAY` (visitante). Responde `404` si la competición no existe en la temporada.

| Parámetro | Tipo | Descripción |
| --- | --- | --- |
| `season` | entero | Temporada |
| `is_complete` | booleano | `true`: filas sin partidos pendientes; `false`: filas con partidos pendientes |

```bash
curl "http://localhost:8000/v1/competitions/PL/team-stats"
```

```jsonc
{
  "source": "calculated",
  "data_as_of": "2026-12-15T01:32:02Z",
  "items": [
    {
      "competition_code": "PL",
      "season": 2026,
      "team_id": 57,
      "phase_scope": "LEAGUE",
      "venue_scope": "TOTAL",
      "played": 15,
      "won": 10,
      "drawn": 4,
      "lost": 1,
      "goals_for": 25,
      "goals_against": 12,
      "goal_difference": 13,
      "points": 34,
      "clean_sheets": 7,
      "failed_to_score": 1,
      "form_last5": "DDDDW",
      "last_match_utc": "2026-12-13T14:00:00Z",
      "is_complete": false,
      "matches_remaining": 23,
      "source": "calculated",
      "computed_from_max_source_update": "2026-12-15T00:20:32Z",
      "computed_at": "2026-12-16T17:34:03.393234Z"
    }
    // ...
  ]
}
```

Para la tabla general hay que quedarse con las filas `venue_scope = "TOTAL"`. Las filas se ordenan por fase, condición e ID de equipo, no por puntos.

## GET /competitions/{code}/standings

Tabla de posiciones publicada por football-data.org, ordenada por posición. Responde `404` si la competición no existe en la temporada.

| Parámetro | Tipo | Descripción |
| --- | --- | --- |
| `season` | entero | Temporada |
| `standing_type` | `TOTAL`, `HOME`, `AWAY` o `ALL` | Tipo de tabla. Por defecto, `TOTAL`. `ALL` devuelve las tres |
| `stage` | texto | Etapa: `REGULAR_SEASON` (PL) o `LEAGUE_STAGE` (CL) |
| `group_name` | texto | Grupo, con coincidencia exacta. Hoy ninguna competición tiene grupos |
| `as_of` | fecha y hora | Devuelve la tabla conocida en ese momento |

```bash
curl "http://localhost:8000/v1/competitions/PL/standings"
```

```jsonc
{
  "source": "official",
  "data_as_of": "2026-12-16T16:42:13.724870Z",
  "as_of": null,
  "items": [
    {
      "competition_code": "PL",
      "season": 2026,
      "standing_type": "TOTAL",
      "stage": "REGULAR_SEASON",
      "group_name": null,
      "team_id": 57,
      "position": 1,
      "played": 15,
      "won": 10,
      "draw": 4,
      "lost": 1,
      "points": 34,
      "goals_for": 25,
      "goals_against": 12,
      "goal_difference": 13,
      "form": "W,D,D,D,D",
      "source_matchday": null,
      "source": "official",
      "first_seen_utc": "2026-12-16T16:42:13.724870Z",
      "last_seen_utc": "2026-12-16T17:13:31.360076Z"
    }
    // ...
  ]
}
```

La fila trae `team_id` pero no el nombre; se cruza con `/teams?competition_code=PL`.

### Consultas históricas con `as_of`

El pipeline guarda una versión nueva solo cuando la tabla cambia. `as_of` elige la última versión vista hasta ese momento:

```bash
curl "http://localhost:8000/v1/competitions/PL/standings?as_of=2026-12-16T18:00:00Z"
```

La respuesta repite el valor pedido en `as_of`; sin ese parámetro, vale `null`. Si la fecha es anterior a la primera versión guardada, devuelve `200` con la lista vacía. La fecha es la de captura del pipeline, no la del partido.

### Diferencias con `team-stats`

| | `standings` | `team-stats` |
| --- | --- | --- |
| Origen | Oficial | Calculado desde los partidos |
| Incluye posición | Sí | No |
| Empates | `draw` | `drawn` |
| Últimos partidos | `form`: `"W,D,D,D,D"`, **el más reciente primero** | `form_last5`: `"DDDDW"`, **el más reciente al final** |
| Historial con `as_of` | Sí | No |

Los dos valores de la tabla corresponden al mismo equipo (Arsenal) y a los mismos cinco partidos. Las letras son `W` (ganado), `D` (empatado) y `L` (perdido).

## GET /competitions/{code}/scorers

Goleadores publicados por football-data.org, en el orden de la fuente. Responde `404` si la competición no existe en la temporada.

| Parámetro | Tipo | Descripción |
| --- | --- | --- |
| `season` | entero | Temporada |
| `as_of` | fecha y hora | Igual que en `standings` |

```bash
curl "http://localhost:8000/v1/competitions/PL/scorers"
```

```jsonc
{
  "source": "official",
  "data_as_of": "2026-12-16T16:42:19.494699Z",
  "as_of": null,
  "items": [
    {
      "competition_code": "PL",
      "season": 2026,
      "rank_in_source": 1,
      "player_id": 38101,
      "player_name": "Erling Haaland",
      "nationality": "Norway",
      "position": null,
      "team_id": 65,
      "played_matches": 15,
      "goals": 13,
      "assists": null,
      "penalties": 1,
      "limit_requested": 20,
      "source": "official",
      "first_seen_utc": "2026-12-16T16:42:19.494699Z",
      "last_seen_utc": "2026-12-16T17:13:36.409046Z"
    }
    // ...
  ]
}
```

El pipeline pide 20 goleadores por competición (`limit_requested`), así que la lista no es completa. `assists` y `penalties` en `null` significan que la fuente no informó el dato, no que sean cero.

## GET /meta/freshness

Estado de actualización de las 11 tablas Gold registradas, incluidas algunas que la API no expone. No recibe parámetros.

```bash
curl "http://localhost:8000/v1/meta/freshness"
```

```jsonc
{
  "source": "gold",
  "data_as_of": "2026-12-16T17:34:03.393234Z",
  "items": [
    {
      "dataset": "fact_matches",
      "last_successful_run_utc": "2026-12-16T17:34:03.393234Z",
      "source_data_as_of": "2026-12-16T16:42:56.165847Z",
      "row_count": 524
    }
    // ...
  ]
}
```

Para saber si el pipeline está corriendo, mirar `last_successful_run_utc`. `source_data_as_of` puede quedar atrás sin que haya un problema: en las tablas basadas en equipos y partidos solo avanza cuando cambia el contenido.

## GET /health

Responde `200` si el servidor está en pie. No lleva `/v1` ni pide token, no consulta el almacenamiento y no informa si los datos están al día.

```json
{"status": "ok"}
```

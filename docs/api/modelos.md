# Modelos de respuesta

Campos de cada elemento, tal como los definen los modelos de `api/models.py`. Un campo marcado como «puede ser `null`» siempre está presente en la respuesta, aunque no tenga dato.

Los valores indicados con «hoy» describen los datos cargados al 16/12/2026 y pueden cambiar.

## Competition

Una competición en una temporada.

| Campo | Tipo | Puede ser `null` | Descripción |
| --- | --- | --- | --- |
| `competition_code` | texto | No | Código de la competición: `PL` o `CL` |
| `season` | entero | No | Año de inicio de la temporada |
| `competition_id` | entero | Sí | ID en football-data.org |
| `competition_name` | texto | Sí | Nombre de la competición |
| `competition_type` | texto | Sí | Tipo: `LEAGUE` o `CUP` |
| `season_id` | entero | Sí | ID de la temporada en football-data.org |
| `season_start_date` | fecha | Sí | Inicio de la temporada, según la fuente |
| `season_end_date` | fecha | Sí | Fin de la temporada, según la fuente |
| `area_code` | texto | Sí | Código del país o región |
| `area_name` | texto | Sí | País o región |
| `format` | texto | Sí | Formato asignado por el pipeline: `REGULAR_SEASON` o `LEAGUE_PHASE_36` |

## Team

Un equipo y las competiciones que juega.

| Campo | Tipo | Puede ser `null` | Descripción |
| --- | --- | --- | --- |
| `team_id` | entero | No | ID del equipo |
| `name` | texto | No | Nombre completo |
| `short_name` | texto | Sí | Nombre corto |
| `tla` | texto | Sí | Sigla de tres letras |
| `founded` | entero | Sí | Año de fundación |
| `address` | texto | Sí | Dirección |
| `venue` | texto | Sí | Estadio |
| `club_colors` | texto | Sí | Colores |
| `website` | texto | Sí | Sitio web |
| `crest_url` | texto | Sí | URL del escudo |
| `area_id` | entero | Sí | ID del país o región |
| `area_code` | texto | Sí | Código del país o región |
| `area_name` | texto | Sí | País o región |
| `coach_id` | entero | Sí | ID del entrenador o entrenadora |
| `coach_name` | texto | Sí | Nombre del entrenador o entrenadora |
| `coach_nationality` | texto | Sí | Nacionalidad del entrenador o entrenadora |
| `coach_date_of_birth` | fecha | Sí | Fecha de nacimiento del entrenador o entrenadora |
| `last_updated` | fecha y hora | Sí | Última modificación informada por la fuente |
| `competition_codes` | lista de texto | No | Competiciones que juega; si se filtró por competición, solo esa |

## Match

Un partido. Los datos de equipos y competición vienen incluidos para evitar consultas extra.

| Campo | Tipo | Puede ser `null` | Descripción |
| --- | --- | --- | --- |
| `competition_code` | texto | No | Código de la competición: `PL` o `CL` |
| `season` | entero | No | Año de inicio de la temporada |
| `match_id` | entero | No | ID del partido |
| `utc_date` | fecha y hora | No | Fecha y hora de inicio, en UTC |
| `status` | texto | No | Estado informado por la fuente, por ejemplo `FINISHED` o `TIMED` |
| `matchday` | entero | Sí | Número de jornada |
| `stage` | texto | No | Etapa: `REGULAR_SEASON` (PL) o `LEAGUE_STAGE` (CL) |
| `group_name` | texto | Sí | Grupo; hoy siempre `null` |
| `venue` | texto | Sí | Estadio; hoy siempre `null` |
| `area_code` | texto | Sí | Código del país o región |
| `area_name` | texto | Sí | País o región |
| `competition_id` | entero | Sí | ID en football-data.org |
| `competition_name` | texto | Sí | Nombre de la competición |
| `competition_type` | texto | Sí | Tipo: `LEAGUE` o `CUP` |
| `season_start_date` | fecha | Sí | Inicio de la temporada, según la fuente |
| `season_end_date` | fecha | Sí | Fin de la temporada, según la fuente |
| `home_team_id` | entero | No | ID del equipo local |
| `home_team_name` | texto | Sí | Nombre del equipo local |
| `home_team_short_name` | texto | Sí | Nombre corto del equipo local |
| `home_team_tla` | texto | Sí | Sigla del equipo local |
| `away_team_id` | entero | No | ID del equipo visitante |
| `away_team_name` | texto | Sí | Nombre del equipo visitante |
| `away_team_short_name` | texto | Sí | Nombre corto del equipo visitante |
| `away_team_tla` | texto | Sí | Sigla del equipo visitante |
| `score_winner` | texto | Sí | Ganador según la fuente: `HOME_TEAM`, `AWAY_TEAM` o `DRAW` |
| `score_duration` | texto | Sí | Duración según la fuente; hoy siempre `REGULAR` |
| `score_full_time_home` | entero | Sí | Goles del local al final |
| `score_full_time_away` | entero | Sí | Goles del visitante al final |
| `score_half_time_home` | entero | Sí | Goles del local al descanso |
| `score_half_time_away` | entero | Sí | Goles del visitante al descanso |
| `phase_scope` | texto | No | Fase: `LEAGUE` (liga) o `KNOCKOUT` (eliminación directa) |
| `result_1x2` | texto | Sí | Resultado: `HOME_WIN`, `DRAW` o `AWAY_WIN` |
| `is_finished` | booleano | No | `true` si `status` es `FINISHED` |

## TeamSeasonStats

Estadísticas calculadas de un equipo, para una fase y una condición.

| Campo | Tipo | Puede ser `null` | Descripción |
| --- | --- | --- | --- |
| `competition_code` | texto | No | Código de la competición: `PL` o `CL` |
| `season` | entero | No | Año de inicio de la temporada |
| `team_id` | entero | No | ID del equipo |
| `phase_scope` | texto | No | Fase: `LEAGUE` (liga) o `KNOCKOUT` (eliminación directa) |
| `venue_scope` | texto | No | Condición: `TOTAL`, `HOME` (local) o `AWAY` (visitante) |
| `played` | entero | No | Partidos jugados |
| `won` | entero | No | Ganados |
| `drawn` | entero | No | Empatados |
| `lost` | entero | No | Perdidos |
| `goals_for` | entero | Sí | Goles a favor; `null` en `KNOCKOUT` |
| `goals_against` | entero | Sí | Goles en contra; `null` en `KNOCKOUT` |
| `goal_difference` | entero | Sí | Diferencia de gol; `null` en `KNOCKOUT` |
| `points` | entero | Sí | Puntos; `null` en `KNOCKOUT` |
| `clean_sheets` | entero | Sí | Partidos sin recibir goles; `null` en `KNOCKOUT` |
| `failed_to_score` | entero | Sí | Partidos sin convertir; `null` en `KNOCKOUT` |
| `form_last5` | texto | Sí | Hasta cinco últimos resultados, del más viejo al más reciente |
| `last_match_utc` | fecha y hora | Sí | Fecha del último partido terminado |
| `is_complete` | booleano | No | `true` si no quedan partidos pendientes cargados para esa fila |
| `matches_remaining` | entero | Sí | Partidos cargados sin terminar ni cancelar |
| `source` | texto | No | Origen de los datos |
| `computed_from_max_source_update` | fecha y hora | Sí | Última modificación, según la fuente, de los partidos usados |
| `computed_at` | fecha y hora | No | Momento del cálculo |

## Standing

Una fila de la tabla de posiciones oficial.

| Campo | Tipo | Puede ser `null` | Descripción |
| --- | --- | --- | --- |
| `competition_code` | texto | No | Código de la competición: `PL` o `CL` |
| `season` | entero | No | Año de inicio de la temporada |
| `standing_type` | texto | No | Tipo de tabla: `TOTAL`, `HOME` o `AWAY` |
| `stage` | texto | No | Etapa: `REGULAR_SEASON` (PL) o `LEAGUE_STAGE` (CL) |
| `group_name` | texto | Sí | Grupo; hoy siempre `null` |
| `team_id` | entero | No | ID del equipo |
| `position` | entero | No | Posición en la tabla |
| `played` | entero | No | Partidos jugados |
| `won` | entero | No | Ganados |
| `draw` | entero | No | Empatados |
| `lost` | entero | No | Perdidos |
| `points` | entero | No | Puntos |
| `goals_for` | entero | No | Goles a favor |
| `goals_against` | entero | No | Goles en contra |
| `goal_difference` | entero | No | Diferencia de gol |
| `form` | texto | Sí | Últimos resultados separados por coma, del más reciente al más viejo |
| `source_matchday` | entero | Sí | Jornada informada por la fuente; hoy siempre `null` |
| `source` | texto | No | Origen de los datos |
| `first_seen_utc` | fecha y hora | No | Primera vez que el pipeline vio esta versión |
| `last_seen_utc` | fecha y hora | No | Última vez que el pipeline confirmó esta versión |

## Scorer

Una fila de la lista oficial de goleadores.

| Campo | Tipo | Puede ser `null` | Descripción |
| --- | --- | --- | --- |
| `competition_code` | texto | No | Código de la competición: `PL` o `CL` |
| `season` | entero | No | Año de inicio de la temporada |
| `rank_in_source` | entero | No | Orden en la lista de la fuente |
| `player_id` | entero | No | ID de la persona |
| `player_name` | texto | No | Nombre |
| `nationality` | texto | Sí | Nacionalidad |
| `position` | texto | Sí | Puesto en el campo; hoy `null` en PL |
| `team_id` | entero | Sí | ID del equipo |
| `played_matches` | entero | Sí | Partidos jugados |
| `goals` | entero | No | Goles |
| `assists` | entero | Sí | Asistencias; `null` si la fuente no las informó |
| `penalties` | entero | Sí | Goles de penal; `null` si la fuente no los informó |
| `limit_requested` | entero | No | Cantidad de goleadores pedida a la fuente |
| `source` | texto | No | Origen de los datos |
| `first_seen_utc` | fecha y hora | No | Primera vez que el pipeline vio esta versión |
| `last_seen_utc` | fecha y hora | No | Última vez que el pipeline confirmó esta versión |

## FreshnessRecord

Estado de actualización de una tabla Gold.

| Campo | Tipo | Puede ser `null` | Descripción |
| --- | --- | --- | --- |
| `dataset` | texto | No | Nombre de la tabla Gold |
| `last_successful_run_utc` | fecha y hora | Sí | Última corrida exitosa del pipeline |
| `source_data_as_of` | fecha y hora | Sí | Dato de origen más reciente usado en la tabla |
| `row_count` | entero | Sí | Cantidad de filas |

## Respuestas

| Modelo | `source` | Contenido |
| --- | --- | --- |
| `CompetitionsResponse` | `gold` | `items`: lista de Competition |
| `TeamsResponse` | `gold` | `items`: lista de Team |
| `TeamResponse` | `gold` | `team`: Team |
| `MatchesResponse` | `gold` | `items`: lista de Match |
| `MatchResponse` | `gold` | `match`: Match |
| `TeamSeasonStatsResponse` | `calculated` | `items`: lista de TeamSeasonStats |
| `StandingsResponse` | `official` | `items`: lista de Standing |
| `ScorersResponse` | `official` | `items`: lista de Scorer |
| `FreshnessResponse` | `gold` | `items`: lista de FreshnessRecord |

Todas incluyen `data_as_of` (fecha y hora, o `null`). `StandingsResponse` y `ScorersResponse` incluyen además `as_of`.

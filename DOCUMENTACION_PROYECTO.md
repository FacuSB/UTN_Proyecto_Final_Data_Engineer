# Documentación Integral del Proyecto: Pipeline de Análisis de Fútbol

## 1. Visión general y objetivo

Este proyecto implementa un pipeline de ingeniería de datos de punta a punta para recopilar, normalizar, validar y exponer datos de fútbol de la temporada **2026-27** (`season=2026` en la fuente) correspondientes a la **UEFA Champions League (`CL`)** y la **Premier League (`PL`)**.

El stack tecnológico principal está compuesto por:
- **Fuente de datos:** API REST v4 de [football-data.org](https://www.football-data.org/).
- **Almacenamiento y formato de tablas:** Cloudflare R2 (almacenamiento compatible con S3) + **Delta Lake** (`deltalake` / PyArrow / DataFusion).
- **Transformación y análisis:** Python 3.13, `pandas`, `pyarrow`.
- **Orquestación:** **Prefect** + `nbclient` / `nbformat` para ejecutar notebooks parametrizadas.
- **Contratos de lectura:** **Pydantic v2** y un repositorio de solo lectura (`GoldRepository`).
- **Testing:** `unittest` (39 tests automatizados).

---

## 2. Arquitectura Medallion y organización en el data lake

Todas las tablas se almacenan como tablas **Delta Lake** dentro del bucket configurado en `config/config.conf`, bajo el prefijo raíz (`root_prefix`, por ejemplo `proyecto_final/`):

```text
<bucket>/<root_prefix>/
├── bronze/
│   └── football_data/
│       ├── api_responses        # Respuestas HTTP crudas (JSON) de la API
│       ├── teams_current        # Estado crudo actual de equipos por competición/temporada
│       └── matches_current      # Estado crudo actual de partidos por competición/temporada
├── silver/
│   └── football_data/
│       ├── teams_current        # Equipos normalizados y deduplicados
│       ├── matches_current      # Partidos normalizados y deduplicados
│       ├── standings_snapshots  # Snapshots normalizados de posiciones (append-only)
│       └── scorers_snapshots    # Snapshots normalizados de goleadores (append-only)
├── gold/
│   └── football_data/
│       ├── dim_competitions
│       ├── dim_teams
│       ├── bridge_team_competition
│       ├── ref_stage_phase
│       ├── fact_matches
│       ├── team_season_stats_calc
│       ├── standings_official_snapshots
│       ├── standings_official_latest
│       ├── top_scorers_snapshots
│       ├── top_scorers_latest
│       ├── standings_reconciliation
│       ├── dq_results
│       └── pipeline_freshness
└── _state/
    ├── ingestion_runs           # Registro de corridas Bronze
    ├── silver_ingestion_state   # Checkpoints incrementales de Silver
    └── gold_ingestion_state     # Checkpoints incrementales de Gold
```

> **Nota sobre concurrencia:** La configuración de Delta utiliza `AWS_S3_ALLOW_UNSAFE_RENAME=true`, lo que no coordina escritores concurrentes. Por eso las ingestas y cargas deben ejecutarse de a una por vez.

---

## 3. Estructura del repositorio

```text
ProyectoFinal/
├── api/
│   ├── gold_repository.py       # Repositorio de solo lectura sobre Gold con caché e invalidación por versión
│   ├── main.py                  # Servidor HTTP con FastAPI
│   └── models.py                # Modelos Pydantic v2 del contrato público de lectura
├── config/
│   ├── config.example.conf      # Plantilla de configuración (versionada)
│   └── config.conf              # Configuración real con credenciales (excluida de Git)
├── docs/
│   ├── api/                     # Documentación de la API: endpoints, modelos, OpenAPI y despliegue
│   └── arquitectura.svg         # Diagrama de arquitectura
├── flows/
│   ├── daily_pipeline.py        # Flow Prefect: Bronze incremental -> Silver incremental -> Gold incremental
│   └── deploy_cloud.py          # Despliegue en Prefect Cloud (work pool administrado)
├── notebooks/
│   ├── 00_exploracion_api.ipynb             # Pruebas manuales de endpoints y límites de la API
│   ├── 00_preparar_estructura_minio.ipynb   # Creación de prefijos iniciales en el bucket R2
│   ├── 01_ingesta_bronze.ipynb              # Ingesta full e incremental hacia Bronze
│   ├── 02_carga_silver.ipynb                # Carga completa inicial de Silver + checkpoints
│   ├── 02_carga_silver_incremental.ipynb    # Carga incremental de Silver usando watermarks y MERGE
│   ├── 03_carga_gold.ipynb                  # Carga completa inicial de Gold + checkpoints + DQ
│   ├── 03_carga_gold_incremental.ipynb      # Carga incremental de Gold + validación DQ + frescura
│   ├── Exploracion_bronze copy.ipynb        # Inspección solo lectura de Bronze
│   ├── Exploracion_silver.ipynb             # Inspección solo lectura de Silver
│   └── Exploracion_gold.ipynb               # Inspección solo lectura de Gold, DQ y frescura
├── tests/
│   ├── test_api_http.py             # Tests del servidor HTTP y del contrato OpenAPI
│   ├── test_daily_pipeline.py       # Tests del flow Prefect y propagación de variables de entorno
│   ├── test_gold_api_contract.py    # Tests de GoldRepository, modelos Pydantic, as_of y caché
│   ├── test_gold_base.py            # Tests de dimensiones, hechos, stats calculadas y checkpoints Gold
│   ├── test_gold_official.py        # Tests de snapshots oficiales, latest y conciliación
│   ├── test_gold_quality.py         # Tests de reglas DQ (frescura, volumen, mismatch consecutivo)
│   └── test_silver_snapshots.py     # Tests de normalización e idempotencia de snapshots Silver
├── utils/
│   ├── conexion.py                  # Conexión validada al data lake (Cloudflare R2)
│   ├── silver.py                    # Transformaciones compartidas de teams y matches para Silver
│   ├── silver_snapshots.py          # Normalización y MERGE de snapshots de standings y scorers
│   └── gold.py                      # Transformaciones Gold, stats, snapshots, conciliación, DQ y frescura
├── render.yaml                  # Configuración del servicio en Render
├── requirements-api.txt         # Dependencias mínimas de la API
├── requirements.txt
└── README.md
```

---

## 4. Configuración (`config/config.conf`)

La configuración se divide en 5 secciones (ver plantilla en `config/config.example.conf`):
1. `[football_data]`: `token` de la API y `base_url` (`https://api.football-data.org/v4`).
2. `[minio]` (Cloudflare R2 o MinIO): `endpoint_url`, `bucket`, `root_prefix`, `access_key`, `secret_key`, `secure`.
3. `[pipeline]`:
   - `competitions = CL,PL`
   - `season = 2026`
   - `dias_atras = 3` y `dias_adelante = 60` (ventana UTC para el modo incremental de partidos en Bronze).
   - `scorers_limit = 20` (límite explícito pedido al endpoint de goleadores).
4. `[gold]`:
   - `freshness_warn_hours = 14`, `freshness_fail_hours = 26`
   - `mismatch_fail_after_runs = 2`
   - `volume_check_severity = WARN`
   - Volúmenes esperados (`expected_pl_teams = 20`, `expected_pl_league_matches = 380`, `expected_cl_teams = 36`, `expected_cl_league_matches = 144`).
5. `[gold_api_readonly]`: credenciales separadas de solo lectura (en R2 abarcan el bucket completo; en MinIO se pueden limitar a `gold/`) para el repositorio de consumo.

---

## 5. Detalle del flujo por capas

### 5.1. Capa Bronze (`01_ingesta_bronze.ipynb`)

- **Propósito:** Conservar los datos crudos tal como llegan de `football-data.org` junto con metadatos de extracción (`run_id`, `requested_at_utc`, `http_status`, `payload_sha256`, `ingested_at_utc`).
- **Modos de ejecución:**
  - `full`: descarga la temporada completa disponible de partidos, equipos, posiciones y goleadores.
  - `incremental`: consulta partidos dentro de la ventana móvil `[hoy - dias_atras, hoy + dias_adelante]` (sumando 1 día a `dateTo` porque es exclusivo en la API) y vuelve a consultar equipos, posiciones y goleadores para capturar nuevas fotografías.
- **Tablas que escribe:**
  - `bronze/football_data/api_responses`: guarda cada respuesta HTTP exitosa completa.
  - `bronze/football_data/teams_current` y `matches_current`: tablas de estado actual actualizadas por `MERGE` usando `(competition_code, season, entity_id)`.
  - `_state/ingestion_runs`: auditoría de cada ejecución exitosa.
- **Seguridad:** Tiene una etapa de previsualización que consulta la API sin escribir en el data lake; solo persiste cuando `CONFIRMAR_EJECUCION` / `BRONZE_CONFIRM=true` está activo.

### 5.2. Capa Silver (`02_carga_silver.ipynb` y `02_carga_silver_incremental.ipynb`)

- **Propósito:** Limpiar, tipar, deduplicar y normalizar los JSON crudos de Bronze sin guardar `raw_json` ni `raw_payload`.
- **Lógica compartida (`utils/silver.py` y `utils/silver_snapshots.py`):**
  - `teams_current` y `matches_current`: filtran por `competitions` y `season`, validan campos obligatorios, deduplican por `(competition_code, season, entity_id)` conservando el último `ingested_at_utc`, y aplican `MERGE` por clave evitando reescrituras si `payload_sha256` no cambió.
  - `standings_snapshots` y `scorers_snapshots`: parsean las respuestas de `api_responses`, normalizan los registros en un formato estable, calculan `content_sha256` y generan un `snapshot_id`. Se mantienen **append-only**: si llega un snapshot con el mismo contenido, solo se actualiza `last_seen_utc` preservando `first_seen_utc`.
- **Checkpoints (`_state/silver_ingestion_state`):**
  - Guarda para cada una de las 4 fuentes (`teams`, `matches`, `standings_snapshots`, `scorers_snapshots`) la `source_version` de Bronze procesada, el watermark UTC (`last_ingested_at_utc`) y la `scope_signature` (competiciones, temporada y versión de transformación).
  - **Incremental:** Si la versión de Bronze no cambió respecto al checkpoint, saltea la lectura (`sin_cambios = True`). Si cambió, lee desde `>= watermark` para no perder registros empatados en el mismo timestamp y hace `MERGE`. Si cambia el alcance o la versión de transformación, exige ejecutar la carga completa (`02_carga_silver.ipynb`).

### 5.3. Capa Gold (`03_carga_gold.ipynb` y `03_carga_gold_incremental.ipynb`)

- **Propósito:** Exponer un modelo analítico confiable, métricas calculadas de temporada, series históricas oficiales, conciliación entre lo calculado y lo oficial, controles de calidad (DQ) y frescura.
- **Tablas del modelo (`utils/gold.py`):**
  1. **Tablas base dimensionales y de hechos:**
     - `dim_competitions`: metadatos de competición y temporada (`format` como `LEAGUE` o `HYBRID`).
     - `dim_teams`: dimensión global de equipos por `team_id`.
     - `bridge_team_competition`: relación `(competition_code, season, team_id)`.
     - `ref_stage_phase`: mapeo explícito de `stage` de la API a `phase_scope` (`LEAGUE` o `KNOCKOUT`). Actualmente mapea `CL/LEAGUE_STAGE` y `PL/REGULAR_SEASON` a `LEAGUE`; cualquier etapa nueva no mapeada hace fallar la validación para evitar clasificaciones erróneas.
     - `fact_matches`: partidos con `phase_scope`, `result_1x2` (`1`, `X`, `2`) e `is_finished`.
  2. **Estadísticas calculadas (`team_season_stats_calc`):**
     - Calculadas de forma idempotente a partir de `fact_matches` para cada combinación `(competition_code, season, team_id, phase_scope, venue_scope)` donde `venue_scope` es `TOTAL`, `HOME` o `AWAY`.
     - Solo considera partidos `FINISHED` para W/D/L y goles.
     - En `LEAGUE` calcula goles, diferencia, puntos, `clean_sheets` y `failed_to_score`; en `KNOCKOUT` esos campos quedan nulos hasta verificar la semántica de marcadores tras prórroga/penales (`knockout_goals_verified = false`).
     - `form_last5` ordena los últimos 5 resultados del más antiguo al más reciente. `matches_remaining` cuenta partidos presentes en Silver que no están `FINISHED` ni `CANCELLED`.
  3. **Snapshots oficiales y vistas `latest`:**
     - `standings_official_snapshots` y `top_scorers_snapshots`: conservan el historial oficial append-only desde Silver (actualizando solo `last_seen_utc` ante snapshots repetidos).
     - `standings_official_latest` y `top_scorers_latest`: publican la fotografía más reciente por competición y temporada (y soportan consultas `as_of` usando el mayor `first_seen_utc <= as_of`).
  4. **Conciliación (`standings_reconciliation`):**
     - Compara la tabla `TOTAL` oficial contra `LEAGUE / TOTAL` calculado en `team_season_stats_calc`.
     - Clasifica cada equipo como `OK` (coincide), `STALE` (hay un partido `FINISHED` más reciente que el snapshot oficial) o `MISMATCH` (diferencia no explicada por antigüedad).
  5. **Calidad de datos y frescura (`dq_results` y `pipeline_freshness`):**
     - Se ejecutan en cada corrida, incluso si no hubo cambios de versión en Silver.
     - Validan integridad de tablas base, aritmética de estadísticas (`played == won + drawn + lost`, puntos, goles), posiciones contiguas en standings, rango de penales en goleadores, volúmenes esperados, frescura (`14h` WARN / `26h` FAIL) y mismatches consecutivos (`>= 2` corridas seguidas en `MISMATCH` genera `FAIL`).
     - **Protección ante fallos:** Si algún check da `FAIL`, se registra en `dq_results` y `pipeline_freshness` (sin sobrescribir `last_successful_run_utc`), **se conservan intactas** las tablas `*_latest` y los checkpoints anteriores en `_state/gold_ingestion_state`, y la corrida falla explícitamente.
- **Estrategia incremental de Gold:**
  - Aplica `MERGE` sobre las tablas base (`dim_*`, `bridge_*`, `ref_stage_phase`, `fact_matches`) sin borrar entidades ausentes.
  - Conserva snapshots oficiales append-only con `merge_gold_snapshot_table`.
  - Solo si los controles DQ no tienen `FAIL`, reemplaza las tablas derivadas (`team_season_stats_calc`, `standings_official_latest`, `top_scorers_latest`, `standings_reconciliation`) y actualiza `_state/gold_ingestion_state`.

---

## 6. Orquestación diaria (`flows/daily_pipeline.py`)

El flow de Prefect `football-daily-pipeline` encadena las tres notebooks incrementales en orden estricto:
1. `ingesta-bronze-incremental` (`01_ingesta_bronze.ipynb` con `BRONZE_MODE=incremental`, `BRONZE_CONFIRM=true`)
2. `carga-silver-incremental` (`02_carga_silver_incremental.ipynb` con `SILVER_CONFIRM=true`)
3. `carga-gold-incremental` (`03_carga_gold_incremental.ipynb` con `GOLD_CONFIRM=true` y `GOLD_RUN_ID=<flow_run.id>`)

Si una etapa falla, las siguientes no se ejecutan. Está configurado con un cron `0 0,12 * * *` en zona horaria `America/Argentina/Buenos_Aires` (00:00 y 12:00 hs).

---

## 7. Repositorio de lectura y contratos (`api/`)

- `api/models.py`: define modelos inmutables (`frozen=True`, `extra="forbid"`) para competiciones, equipos, partidos, estadísticas de temporada, posiciones, goleadores y frescura. Todas las respuestas incluyen `data_as_of` y `source` (`gold`, `calculated` u `official`, según el origen), omitiendo hashes internos, `raw_*`, IDs de corrida o versiones Delta.
- `api/gold_repository.py`: clase `GoldRepository` que lee directamente desde `gold/football_data` usando las credenciales de solo lectura `[gold_api_readonly]`.
  - Expone métodos equivalentes a endpoints REST (`/competitions`, `/teams`, `/teams/{id}`, `/matches`, `/matches/{id}`, `/competitions/{code}/team-stats`, `/competitions/{code}/standings`, `/competitions/{code}/scorers`, `/meta/freshness`).
  - Soporta consultas históricas `as_of` en UTC sobre los snapshots oficiales.
  - Mantiene un caché LRU en memoria (hasta 12 proyecciones) que se invalida automáticamente cuando cambian las versiones Delta registradas en `pipeline_freshness`.
  - Con el servidor HTTP, las versiones se revisan como máximo una vez por minuto.
- `api/main.py`: servidor HTTP con FastAPI, protegido con un token. Los endpoints, el contrato OpenAPI y el despliegue en Render están en [docs/api](docs/api/README.md).

---

## 8. Pruebas y operación

### Ejecutar la suite de tests unitarios
```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```
Cubre 72 casos de prueba sobre: snapshots Silver, modelo base Gold, estadísticas calculadas, snapshots oficiales y conciliación, reglas DQ/frescura, orquestación Prefect, contrato de `GoldRepository` y servidor HTTP.

### Ejecutar el pipeline en la nube

El despliegue con Cloudflare R2 y Prefect Cloud está explicado en la sección 4 de Prefect del [README](README.md).

### Ejecutar el pipeline manual o programado con Prefect
- **Corrida manual única:**
  ```powershell
  $env:PREFECT_API_URL = "http://127.0.0.1:4200/api"
  .\.venv\Scripts\python.exe -m flows.daily_pipeline
  ```
- **Servicio programado (en dos terminales):**
  - Terminal 1: `.\.venv\Scripts\prefect.exe server start --host 127.0.0.1`
  - Terminal 2: `$env:PREFECT_API_URL = "http://127.0.0.1:4200/api"; .\.venv\Scripts\python.exe -m flows.daily_pipeline --serve`

# Proyecto Integrador: análisis de fútbol

Proyecto académico para construir un pipeline de datos de fútbol con información de [football-data.org](https://www.football-data.org/), Delta Lake y Cloudflare R2. El alcance inicial se centra en la temporada 2026-27 de la UEFA Champions League y la Premier League.

El proyecto utiliza una arquitectura medallion:

- **Bronze:** conservar los datos recibidos de la fuente y su contexto de extracción.
- **Silver:** normalizar, limpiar y validar los datos.
- **Gold:** preparar tablas y métricas para análisis y visualizaciones.

> **Estado actual:** el repositorio incluye notebooks de ingesta Bronze, cargas Silver completas e incrementales, exploración de Bronze/Silver/Gold, un flow Prefect para Bronze → Silver → Gold, cargas Gold base completa e incremental, estadísticas calculadas, snapshots oficiales y conciliación. También incluye un repositorio Gold de solo lectura y contratos Pydantic; un servidor HTTP con FastAPI expone esos datos ([documentación de la API](docs/api/README.md)); todavía no está publicado.

## Alcance del proyecto

La fuente inicial es la API v4 de football-data.org. La exploración verifica qué recursos están disponibles para las credenciales y el plan de la cuenta antes de diseñar la ingesta.

El diseño previsto contempla:

1. Una carga inicial completa de los datos disponibles para la temporada 2026-27 de Champions League y Premier League.
2. Consultas posteriores para detectar partidos nuevos o actualizados y mantener los datos al día.
3. La conservación de la respuesta de origen en Bronze y su transformación en Silver y Gold.
4. La escritura de tablas Delta en el bucket de Cloudflare R2.

En football-data.org, `season=2026` identifica la temporada que comienza en 2026, es decir, 2026-27. La ingesta debe conservar los estados devueltos por la API; según el momento de la consulta, pueden incluir partidos jugados, pendientes o reprogramados.

## Datos previstos

La exploración actual prueba o contempla estos recursos:

- **Competiciones y temporadas:** identificadores, códigos, nombres y metadatos de temporada disponibles.
- **Partidos:** ID, fecha y hora UTC, estado, jornada, etapa, equipos local y visitante, resultado, última actualización, árbitros y metadatos de competición.
- **Equipos:** identificadores, nombres, siglas, escudos y otros atributos disponibles en la respuesta.
- **Posiciones:** posición, partidos jugados, forma, victorias, empates, derrotas, puntos, goles a favor y en contra, y diferencia de gol.
- **Goleadores:** jugador, equipo, partidos jugados, goles, asistencias y penales, si el endpoint está disponible para la competición y el plan de la cuenta.

Los recursos y campos finales dependerán de la respuesta efectiva de la API. Cuotas, alineaciones y eventos detallados de cada partido no forman parte del alcance inicial.

## Almacenamiento

Los datos y las tablas del proyecto se alojan en un bucket de Cloudflare R2, bajo el prefijo definido en `root_prefix`. También funciona con otro servicio compatible con S3, como MinIO. La organización lógica prevista es:

```text
<bucket>/
└── proyecto_final/
    ├── bronze/
    │   └── football_data/
    ├── silver/
    ├── gold/
    └── _state/
```

Los nombres anteriores son prefijos de objetos, no directorios locales. Las tablas Delta se crearán cuando se escriban datos: cada tabla tendrá su log transaccional `_delta_log` y sus archivos de datos. No es necesario crear tablas Delta vacías solo para representar las capas.

La notebook `00_preparar_estructura_minio.ipynb` puede crear marcadores de cero bytes para que los prefijos vacíos sean visibles en el explorador del bucket. Es una operación distinta de crear una tabla Delta; no elimina objetos existentes.

## Arquitectura

![Arquitectura del pipeline: la API alimenta Bronze, los cambios pasan a Silver y los controles de calidad deciden si se publica Gold](docs/arquitectura.svg)

El diagrama se puede editar abriendo [docs/arquitectura.drawio](docs/arquitectura.drawio) en [diagrams.net](https://app.diagrams.net/).

El entorno local con Docker Compose está en la rama `docker-compose`.

## Estructura del repositorio

```text
.
├── api/
│   ├── __init__.py
│   ├── gold_repository.py
│   ├── main.py
│   └── models.py
├── config/
│   └── config.example.conf
├── docs/
│   ├── api/
│   │   ├── README.md
│   │   ├── despliegue.md
│   │   ├── endpoints.md
│   │   ├── implementacion.md
│   │   ├── modelos.md
│   │   └── openapi.yaml
│   ├── arquitectura.drawio
│   ├── arquitectura.svg
│   └── prefect-flow.png
├── flows/
│   ├── daily_pipeline.py
│   └── deploy_cloud.py
├── notebooks/
│   ├── 00_exploracion_api.ipynb
│   ├── 00_preparar_estructura_minio.ipynb
│   ├── 01_ingesta_bronze.ipynb
│   ├── 02_carga_silver.ipynb
│   ├── 02_carga_silver_incremental.ipynb
│   ├── 03_carga_gold.ipynb
│   ├── 03_carga_gold_incremental.ipynb
│   ├── Exploracion_silver.ipynb
│   └── Exploracion_gold.ipynb
├── utils/
│   ├── __init__.py
│   ├── conexion.py
│   ├── gold.py
│   ├── silver.py
│   └── silver_snapshots.py
├── tests/
│   ├── test_api_http.py
│   ├── test_conexion.py
│   ├── test_daily_pipeline.py
│   ├── test_deploy_cloud.py
│   ├── test_gold_api_contract.py
│   ├── test_gold_base.py
│   ├── test_gold_official.py
│   ├── test_gold_quality.py
│   └── test_silver_snapshots.py
├── .gitignore
├── DOCUMENTACION_PROYECTO.md
├── render.yaml
├── requirements-api.txt
├── requirements.txt
└── README.md
```

- `api/`: servidor HTTP, repositorio Gold de solo lectura y contratos tipados de respuesta.
- `config/`: plantilla de configuración. El archivo local `config.conf` contiene credenciales y no debe versionarse.
- `docs/`: diagrama de arquitectura y documentación de la API.
- `flows/`: flows Prefect para orquestar la ingesta y transformación.
- `notebooks/`: exploraciones y tareas interactivas del proyecto.
- `utils/`: conexión al data lake y transformaciones compartidas de Silver y Gold.
- `tests/`: suite de 67 tests unitarios (`.\.venv\Scripts\python.exe -m unittest discover -s tests -v`).
- `DOCUMENTACION_PROYECTO.md`: documentación integral de arquitectura, capas, DQ, Prefect y consumo.
- `requirements.txt`: dependencias de Python del proyecto completo.
- `requirements-api.txt` y `render.yaml`: dependencias mínimas y configuración para publicar la API en Render.

## Requisitos

- Windows y Python 3.13.x (versión utilizada durante la preparación del entorno).
- Una cuenta y un token de football-data.org con acceso a las competiciones que se quieran consultar.
- Un bucket de Cloudflare R2 y credenciales con permisos de lectura y escritura.

## Preparar el entorno en Windows

Desde PowerShell, en la carpeta raíz del proyecto:

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Dependencias incluidas:

- `deltalake`: lectura y escritura de tablas Delta.
- `pandas` y `pyarrow`: manipulación e intercambio de datos tabulares.
- `requests`: consultas HTTP a la API.
- `minio`: cliente S3 para comprobar el bucket y crear prefijos; funciona con R2.
- `ipykernel`: ejecución de notebooks con el entorno virtual.
- `prefect` y `nbclient`: orquestación y ejecución automatizada de notebooks.
- `pydantic`: modelos tipados del contrato de lectura de Gold.

En VS Code, seleccioná `.venv` como intérprete de Python y como kernel de las notebooks.

## Configuración

1. Crear la configuración local a partir de la plantilla:

   ```powershell
   Copy-Item config\config.example.conf config\config.conf
   ```

2. Completar en `config\config.conf` el token de football-data.org y, en la sección `[minio]`, los datos de conexión de R2.
3. Mantener el archivo `config.conf` fuera de Git. Está incluido en `.gitignore`.

La notebook de exploración también permite proporcionar el token mediante la variable de entorno `FOOTBALL_DATA_TOKEN`; opcionalmente, la URL base puede definirse con `FOOTBALL_DATA_BASE_URL`.

Todas las notebooks obtienen la conexión desde `utils/conexion.py`, que valida el archivo y no muestra credenciales.

La conexión debe usar HTTPS cuando esté disponible; no transmitas credenciales por HTTP en redes no confiables.

La plantilla incluye los parámetros de competición, temporada y ventana que utiliza la notebook Bronze para consultar partidos de forma incremental. `scorers_limit` define el límite explícito de goleadores solicitado (por defecto, 20); ese valor fue aceptado para CL y PL, aunque el máximo del plan no está determinado.

## Notebooks disponibles

### `00_exploracion_api.ipynb`

Permite comprobar el acceso a la API y explorar competiciones, partidos, posiciones, equipos y consultas opcionales como goleadores. Las consultas se ejecutan manualmente y la notebook no persiste los datos. Revisá los límites de llamadas de tu plan antes de ejecutar las celdas. El token se lee desde la variable de entorno o desde `config/config.conf` y no debe imprimirse ni compartirse.

### `00_preparar_estructura_minio.ipynb`

Comprueba la configuración y el acceso al bucket, y puede crear marcadores para los prefijos iniciales del proyecto. No crea tablas Delta ni borra objetos.

### `01_ingesta_bronze.ipynb`

Implementa la carga inicial completa y el modo incremental de Champions League y Premier League para `season=2026` (2026-27). Conserva cada respuesta HTTP exitosa en `bronze/football_data/api_responses`, mantiene tablas Delta de estado actual para partidos y equipos mediante `MERGE`, y registra ejecuciones exitosas en `_state/ingestion_runs`. El endpoint de goleadores recibe el `limit` definido por `pipeline.scorers_limit` y la notebook falla explícitamente si la API devuelve un límite aplicado distinto.

El modo incremental usa la ventana UTC configurada con `dias_atras` y `dias_adelante` para consultar partidos; actualiza equipos y guarda nuevas fotografías de posiciones y goleadores. La API no documenta un filtro de partidos por `lastUpdated`, así que cambios anteriores a esa ventana requieren una reconciliación periódica en modo full. La notebook tiene una etapa de previsualización que consulta la API sin escribir en el data lake y deja disponibles celdas separadas de Pandas para inspeccionar las respuestas JSON completas, partidos, equipos, posiciones y goleadores. La ejecución final reutiliza esas mismas respuestas sin volver a consultar. Solo se persiste al ejecutar la última celda con `CONFIRMAR_EJECUCION = True`, siempre que la configuración siga igual y la previsualización tenga menos de 60 minutos. Ejecutá las ingestas de a una: el almacenamiento S3-compatible configurado no coordina escritores concurrentes.

### `02_carga_silver.ipynb`, `02_carga_silver_incremental.ipynb` y `Exploracion_silver.ipynb`

La primera notebook carga `teams_current` y `matches_current` y procesa el historial Bronze de posiciones y goleadores para crear `standings_snapshots` y `scorers_snapshots`. Los snapshots oficiales se normalizan sin guardar `raw_payload`, se identifican por el hash del contenido normalizado y se mantienen append-only con `first_seen_utc`/`last_seen_utc`. La segunda notebook procesa cambios incrementales desde Bronze y guarda checkpoints para las cuatro fuentes Silver. La notebook de exploración es de solo lectura. La primera corrida completa debe crear las tablas y checkpoints antes de habilitar el flow diario.

### `03_carga_gold.ipynb`, `03_carga_gold_incremental.ipynb` y `Exploracion_gold.ipynb`

La carga Gold construye `dim_competitions`, `dim_teams`, `bridge_team_competition`, `ref_stage_phase`, `fact_matches`, `team_season_stats_calc`, snapshots oficiales y `standings_reconciliation` a partir de Silver. Se usa una dimensión global por `team_id` y una clave global `match_id`; el puente conserva las claves compuestas de competición y temporada. Los stages verificados (`CL/LEAGUE_STAGE` y `PL/REGULAR_SEASON`) se mapean a `LEAGUE`; un stage nuevo sin configuración hace fallar la validación. Las estadísticas calculadas se recomputan completas e idempotentes: W/D/L y goles solo consideran partidos `FINISHED`; los goles/puntos se calculan para `LEAGUE`, mientras que goles, diferencia, clean sheets y failed-to-score de `KNOCKOUT` quedan nulos hasta verificar la semántica de los marcadores tras prórroga/penales. `form_last5` está ordenada de más antigua a más reciente; `matches_remaining` cuenta partidos presentes en Silver que no están `FINISHED` ni `CANCELLED`.

`standings_official_snapshots` y `top_scorers_snapshots` conservan snapshots normalizados de Silver de forma append-only; se identifican por `snapshot_id` y, al reencontrar el mismo contenido, solo se actualiza `last_seen_utc`. Antes de publicar `*_latest` se validan posiciones/aritmética de standings y rango/penalties de goleadores. `as_of` se resuelve usando el mayor `first_seen_utc` que no supere la fecha consultada. `standings_reconciliation` compara `TOTAL` oficial con `LEAGUE/TOTAL` calculado; queda `STALE` cuando un partido de liga `FINISHED` tiene un `source_last_updated` posterior al snapshot oficial, `MISMATCH` ante diferencias no explicadas por antigüedad y `OK` si coincide.

La incremental aplica `MERGE` a las tablas base (sin borrar entidades ausentes), conserva snapshots oficiales y reemplaza `latest`, conciliación y estadísticas calculadas después de validar. La versión de transformaciones forma parte del checkpoint; al cambiar, se exige ejecutar la carga completa. Ambas cargas dejan `GOLD_CONFIRM` desactivado por defecto. La notebook de exploración es read-only e incluye `dq_results` y `pipeline_freshness`.

Cada corrida genera DQ y frescura, incluso cuando no cambió la versión Delta de Silver. Un `FAIL` registra el detalle en `dq_results`, conserva las tablas `*_latest` y los checkpoints anteriores, y hace fallar la corrida; los snapshots oficiales idempotentes pueden guardarse para no perder historial. `pipeline_freshness` registra la corrida y la última ejecución exitosa sin reemplazar esta última cuando falla una validación. Los umbrales de 14/26 horas, el umbral de mismatch persistente y los volúmenes esperados se configuran en `[gold]` de `config.conf`.

### Repositorio de lectura Gold y contrato Pydantic

`api/gold_repository.py` expone lecturas tipadas para competiciones, equipos, partidos, estadísticas calculadas, posiciones oficiales, goleadores y frescura. Los métodos corresponden a `/competitions`, `/teams`, `/teams/{id}`, `/matches`, `/matches/{id}`, `/competitions/{code}/team-stats`, `/competitions/{code}/standings`, `/competitions/{code}/scorers` y `/meta/freshness`. No realiza escrituras. Cada método proyecta columnas explícitas de `gold/football_data`; las respuestas incluyen `source` y `data_as_of` y omiten hashes, `raw_*`, `ingested_at_utc`, IDs de corrida, versiones Delta y credenciales. `as_of` selecciona snapshots oficiales según `first_seen_utc`; los parámetros de fecha se interpretan y devuelven en UTC. El caché local de hasta 12 proyecciones se invalida al cambiar las versiones de tablas registradas en `pipeline_freshness`.

Para separar el acceso de serving de las credenciales de escritura, configurar `[gold_api_readonly]` en `config/config.conf` con una clave independiente. Crear previamente esa identidad con política de solo lectura (en R2 el permiso abarca el bucket completo; en MinIO se puede limitar a `gold/`); el código del repositorio solo forma rutas dentro de `gold/football_data`, pero la restricción efectiva depende de los permisos de esa clave. El endpoint, bucket y `root_prefix` se leen de `[minio]`; las claves de escritura de esa sección no se usan por el repositorio. Los contratos públicos están en `api/models.py`. El servidor HTTP está en `api/main.py`; [despliegue.md](docs/api/despliegue.md) explica cómo ejecutarlo y publicarlo.

Uso directo del repositorio, una vez configurada la conexión y publicada la carga Gold inicial:

```python
from api.gold_repository import GoldRepository

repository = GoldRepository.from_config()
response = repository.list_matches(competition_code="PL", status="FINISHED")
print(response.model_dump(mode="json"))
```

### Prefect: ejecución diaria Bronze → Silver → Gold

El flow `flows/daily_pipeline.py` ejecuta Bronze incremental, Silver incremental y Gold incremental en ese orden; si una etapa falla, las posteriores no se ejecutan. Se programa todos los días a las **00:00 y 12:00**, hora de Argentina. La primera corrida completa de Bronze, Silver y Gold debe estar hecha antes: Silver y Gold necesitan sus tablas y checkpoints iniciales. Prefect propaga el ID de la corrida como `GOLD_RUN_ID`. La ejecución automática configura los modos y confirmaciones; no cambies esas variables en las notebooks para usar Prefect.

![Corrida completa en Prefect: las tareas de Bronze, Silver y Gold terminaron bien en 4 minutos y 37 segundos](docs/prefect-flow.png)

*Corrida incremental real del 16/12/2026 contra Cloudflare R2, vista en un servidor local de Prefect.*

#### 1. Preparar el entorno

Desde PowerShell, en la raíz del repositorio, instalá las dependencias (solo hace falta repetirlo si cambia `requirements.txt`):

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Comprobá que `config/config.conf` tenga el token de football-data.org y los datos de conexión del data lake. No imprimas ni compartas sus credenciales.

#### 2. Ejecutar una corrida manual de prueba

Con las cargas completas iniciales ya listas, ejecutá:

```powershell
$env:PREFECT_API_URL = "http://127.0.0.1:4200/api"
.\.venv\Scripts\python.exe -m flows.daily_pipeline
```

Esta ejecución **realiza llamadas a la API y escribe en el data lake**. Revisá que Bronze y Silver terminen en estado `Completed` en la salida o en el dashboard antes de activar el horario.

#### 3. Activar la programación

Usá dos terminales de PowerShell, ambas abiertas desde la raíz del repositorio:

**Terminal 1: servidor local**

```powershell
.\.venv\Scripts\prefect.exe server start --host 127.0.0.1
```

Si el puerto `4200` ya está ocupado y `http://127.0.0.1:4200` abre el dashboard de Prefect, reutilizá ese servidor; no inicies otro.

**Terminal 2: servicio que registra y atiende el horario**

```powershell
$env:PREFECT_API_URL = "http://127.0.0.1:4200/api"
.\.venv\Scripts\python.exe -m flows.daily_pipeline --serve
```

Dejá ambos servicios funcionando. El dashboard local es `http://127.0.0.1:4200`; allí podés comprobar que el deployment `football-daily-pipeline` esté activo y revisar cada corrida. No inicies dos procesos `--serve` para el mismo deployment.

La computadora debe permanecer encendida y sin suspenderse. Después de reiniciar Windows, iniciá nuevamente el servidor y el proceso `--serve`. Evitá ejecutar otra ingesta al mismo tiempo: el almacenamiento S3-compatible configurado no coordina escritores concurrentes.

#### 4. Ejecutar en la nube con Cloudflare R2 y Prefect Cloud

Con esta opción la computadora puede estar apagada: Prefect Cloud descarga el código de la rama principal de GitHub y lo ejecuta en un work pool administrado.

1. En Cloudflare R2, crear un bucket privado y un token de lectura y escritura limitado a ese bucket. Completar `[minio]` en `config/config.conf` con `endpoint_url = https://<ACCOUNT_ID>.r2.cloudflarestorage.com` y `secure = true`. La sección conserva el nombre `minio` por compatibilidad.
2. Si el bucket está vacío, ejecutar una vez las cargas completas: `01_ingesta_bronze.ipynb`, `02_carga_silver.ipynb` y `03_carga_gold.ipynb`. El flow solo hace cargas incrementales.
3. Subir los cambios a `main` en GitHub.
4. Detener cualquier proceso `--serve` local y desactivar su deployment. Dos ejecuciones simultáneas pueden dañar las tablas Delta.
5. Desde PowerShell, en la raíz del repositorio:

```powershell
Remove-Item Env:PREFECT_API_URL -ErrorAction SilentlyContinue
.\.venv\Scripts\prefect.exe cloud login
.\.venv\Scripts\prefect.exe work-pool create football-managed --type prefect:managed
.\.venv\Scripts\python.exe -m flows.deploy_cloud --guardar-config
.\.venv\Scripts\python.exe -m flows.deploy_cloud --desplegar
.\.venv\Scripts\prefect.exe deployment run "football-daily-pipeline/football-daily-pipeline"
```

`--guardar-config` envía `config.conf` a un bloque Secret de Prefect Cloud, sin la sección `[gold_api_readonly]`. Hay que repetirlo cada vez que cambie la configuración. `--desplegar` deja el horario pausado.

6. Revisar en Prefect Cloud que la corrida termine en `Completed` y cuánto duró. Recién entonces activar el horario de 00:00 y 12:00 de Argentina:

```powershell
.\.venv\Scripts\python.exe -m flows.deploy_cloud --activar
```

El plan gratuito incluye 500 minutos por mes: con dos corridas diarias, cada una puede durar unos 8 minutos. Prefect Cloud solo acepta ciertas imágenes; por eso `IMAGE`, en `flows/deploy_cloud.py`, indica la versión mayor (`3-python3.13`) y no la exacta de `requirements.txt`.

### `02_analisis_bronze.ipynb`

Incluye celdas independientes para mostrar el contenido Pandas de cada archivo Parquet activo encontrado en las tablas Bronze y celdas separadas para sus metadatos Delta y MinIO. La lista refleja el snapshot disponible al crear la notebook; si una ingesta cambia los archivos activos, hay que actualizar las rutas de esas celdas. La notebook es de solo lectura.

## Decisiones de diseño

### ¿Por qué Bronze consulta una ventana de fechas?

La API informa `lastUpdated` en cada partido, pero no documenta un filtro para pedir solo los modificados. Por eso la carga incremental vuelve a consultar los partidos desde 3 días atrás hasta 60 días adelante.

**Costo:** un cambio en un partido anterior a esa ventana no se detecta hasta la próxima carga completa.

### ¿Por qué watermarks y versiones Delta?

Silver necesita saber qué parte de Bronze ya procesó. Cada checkpoint guarda dos datos:

- **La versión Delta de la tabla.** Si no cambió, no se lee ninguna fila.
- **El watermark**, que es la última fecha de ingesta procesada. Si la versión cambió, se lee solo desde ahí.

La comparación es `>=` y no `>`, para no perder registros que compartan la misma marca de tiempo. Releer algunos no genera duplicados, porque `MERGE` trabaja por clave. El checkpoint se guarda después de escribir la tabla: si la carga se corta en el medio, la próxima corrida retoma desde el último punto confirmado.

### ¿Por qué un hash SHA-256?

El hash resume el contenido de cada registro en un valor corto que cambia si cambia cualquier campo. Se usa de tres formas:

| Dónde | Para qué |
|---|---|
| Partidos y equipos | `MERGE` reescribe la fila solo si su hash es distinto |
| Posiciones y goleadores | Identifica cada snapshot: si el contenido se repite, solo se actualiza `last_seen_utc` |
| Respuestas de la API | Permite comprobar que el JSON guardado es el que se recibió |

En partidos y equipos, el JSON se ordena por clave antes de calcular el hash. Así, un cambio en el orden de los campos no se confunde con un cambio en los datos. No se usa `lastUpdated` para esto porque depende de que la fuente lo actualice siempre.

### ¿Qué pasa cuando falla un control de calidad?

Gold se construye en memoria y se controla **antes** de publicarse. Cada control termina en `OK`, `WARN` o `FAIL`.

| Control | Resultado si no se cumple |
|---|---|
| Integridad de claves, estadísticas, posiciones y goleadores | `FAIL` |
| Cantidad de equipos y partidos esperados | `WARN` (configurable) |
| Antigüedad de los datos | `WARN` a las 14 horas, `FAIL` a las 26 |
| Diferencia entre las posiciones calculadas y las oficiales | `WARN` la primera vez, `FAIL` si se repite en dos corridas seguidas |

Un `WARN` queda registrado y no detiene nada. Con un `FAIL`:

1. El detalle se guarda en `dq_results`.
2. Los snapshots oficiales válidos se conservan, para no perder historial.
3. **No se actualizan** las dimensiones, los partidos, las estadísticas ni las tablas `latest`: los consumidores siguen viendo la última versión correcta.
4. Los checkpoints de Gold no avanzan y `pipeline_freshness` mantiene la fecha de la última corrida exitosa.
5. La corrida termina con error en Prefect.

La antigüedad de equipos y partidos se mide desde la última ingesta exitosa, no desde el último cambio: que la API no tenga novedades no significa que los datos estén desactualizados.

La diferencia con las posiciones oficiales se tolera una vez porque la API puede publicar un resultado antes de actualizar la tabla.

### ¿Por qué un solo escritor a la vez?

La configuración de Delta Lake que se usa aquí no coordina escrituras simultáneas. El deployment limita la ejecución a una corrida por vez, y no hay que tener dos entornos escribiendo en el mismo bucket.

## Plan de trabajo

1. Confirmar la carga inicial full de Bronze y establecer Silver con sus checkpoints.
2. Construir las estadísticas calculadas de Gold. **Completado:** las validaciones aritméticas se ejecutan antes de escribir esta tabla.
3. Incorporar snapshots oficiales, `latest` y conciliación. **Completado:** las instantáneas oficiales pasan controles antes de publicar `latest`.
4. Incorporar freshness/DQ y conectar Bronze → Silver → Gold a Prefect. **Completado:** las corridas incrementales evalúan DQ/frescura y no publican `*_latest` al fallar controles.
5. Crear el repositorio de lectura y el contrato de la API. **Completado:** repositorio Gold de solo lectura y modelos Pydantic.
6. Implementar el servidor HTTP. **Completado:** [API con FastAPI](docs/api/README.md), preparada para Render; publicación pendiente.

La API documenta filtros `dateFrom` y `dateTo` para las consultas de partidos, pero no un filtro de lista por `lastUpdated`. Por eso la ingesta diaria vuelve a consultar la ventana de fechas configurada, compara el contenido por ID y requiere reconciliaciones full periódicas para detectar cambios anteriores a esa ventana.

# Implementación de la API

Diseño del servidor HTTP: qué ya existe, qué falta y qué decisiones hay que respetar o confirmar.

## Arquitectura

```text
Cliente ──HTTP──> Servidor ──> GoldRepository ──> Tablas Delta Gold en R2
                  (falta)      (existe)           (las escribe el pipeline)
```

| Pieza | Estado | Responsabilidad |
| --- | --- | --- |
| `api/models.py` | Existe | Modelos de respuesta inmutables, que rechazan campos no declarados |
| `api/gold_repository.py` | Existe | Leer Gold, filtrar, ordenar, resolver `as_of` y mantener el caché |
| Servidor HTTP | Falta | Rutas, validación de parámetros, errores, logs y `/health` |

El servidor no debe contener lógica de datos: cada ruta valida los parámetros, llama a un método del repositorio y devuelve su respuesta.

| Ruta | Método | Tablas Gold |
| --- | --- | --- |
| `/competitions` | `list_competitions` | `dim_competitions` |
| `/teams` | `list_teams` | `dim_teams`, `bridge_team_competition` |
| `/teams/{team_id}` | `get_team` | `dim_teams`, `bridge_team_competition` |
| `/matches` | `list_matches` | `fact_matches` |
| `/matches/{match_id}` | `get_match` | `fact_matches` |
| `/competitions/{code}/team-stats` | `get_team_stats` | `team_season_stats_calc` |
| `/competitions/{code}/standings` | `get_standings` | `standings_official_latest`; con `as_of`, `standings_official_snapshots` |
| `/competitions/{code}/scorers` | `get_scorers` | `top_scorers_latest`; con `as_of`, `top_scorers_snapshots` |
| `/meta/freshness` | `get_freshness` | `pipeline_freshness` |

Todos los métodos leen además `pipeline_freshness` para saber si el caché sigue vigente.

## Configuración

La API usa una clave distinta de la del pipeline, con permiso de solo lectura. `GoldRepository.from_config()` falla si no está configurada.

1. En Cloudflare R2, crear un token de API con permiso **Object Read only**, limitado al bucket del proyecto.
2. Copiar sus claves en `config/config.conf`, archivo que Git ignora:

   ```ini
   [gold_api_readonly]
   access_key =
   secret_key =
   ```

El endpoint, el bucket y el prefijo se toman de `[minio]`, y la temporada por defecto, de `[pipeline]`. El permiso de R2 abarca todo el bucket, incluidas Bronze y Silver; el límite a Gold lo impone el código del repositorio. Como el servidor lee el mismo `config.conf`, en un despliegue hay que usar un archivo donde `[minio]` no incluya las claves de escritura, que el repositorio no necesita.

## Puntos a resolver al implementar

Surgen de revisar el repositorio y de medirlo contra R2 el 16/12/2026.

### Latencia

Cada consulta tardó entre 1,5 y 3,7 segundos, y `/teams` la primera vez 6,6. Son mediciones únicas desde una PC, sin servidor HTTP. Con los datos ya en caché, `list_matches` tardó 1,7 segundos, porque el repositorio vuelve a leer `pipeline_freshness` de R2 en cada lectura de tabla.

**Propuesta:** revisar las versiones como máximo una vez por minuto. Los datos cambian dos veces al día, así que un minuto de demora no afecta. Es un cambio en `GoldRepository`.

### Concurrencia

El caché no está protegido para uso simultáneo. FastAPI atiende las rutas síncronas en varios hilos, por lo que hace falta un bloqueo alrededor del caché y una única instancia del repositorio por proceso.

### Traducción de errores

| Excepción | Respuesta |
| --- | --- |
| `GoldEntityNotFoundError` | 404 |
| Validación de parámetros en el servidor | 422 |
| `RuntimeError` de `pipeline_freshness`, o fallo al leer Delta/R2 | 503 |
| Cualquier otra, incluido `ValueError` | 500 |

`ValueError` no puede traducirse siempre a 422: el repositorio también lo usa para inconsistencias de datos, y los errores de validación de Pydantic son un tipo de `ValueError`. Por eso el servidor debe validar antes de llamar al repositorio, incluida la comparación entre `date_from` y `date_to`.

### Diferencias con el repositorio

Dos comportamientos documentados no existen todavía y los debe agregar el servidor:

- **Competición inexistente:** el repositorio devuelve una lista vacía. Las rutas `/competitions/{code}/...` deben comprobar el código con `list_competitions` y responder 404.
- **`standing_type=ALL`:** debe traducirse a `standing_type=None`.

## Decisiones

| Decisión | Motivo |
| --- | --- |
| FastAPI con Uvicorn | Usa los modelos Pydantic que ya existen y genera Swagger UI. Hay que agregarlos a `requirements.txt` |
| Solo lectura | El pipeline es el único que escribe en Gold |
| Prefijo `/v1` | Permite cambiar el contrato sin romper a los clientes existentes |
| Datos oficiales y calculados separados | Pueden diferir por momentos; el cliente debe saber cuál está usando |
| 404 para una competición de la ruta, lista vacía para un filtro | Distingue un recurso que no existe de una búsqueda sin resultados |
| Sin paginación en v1 | Son 524 partidos por temporada; alcanza con filtros y compresión gzip |
| No exponer `dq_results` ni `standings_reconciliation` | Son controles internos del pipeline |

### Por confirmar

| Tema | Propuesta |
| --- | --- |
| Autenticación | Sin autenticación mientras sea local. Antes de publicarla, definir una clave de acceso y un límite de solicitudes |
| Despliegue | Empezar en local; elegir el servicio cuando el servidor funcione |
| Uso público de los datos | Revisar las condiciones de football-data.org antes de abrir la API a terceros |

## Plan

1. **Servidor base:** dependencias, aplicación, `/health`, formato de errores y `/competitions`.
2. **Resto de los endpoints**, con validación de parámetros.
3. **Rendimiento:** revisión de versiones por minuto, bloqueo del caché y gzip.
4. **Verificación:** pruebas y comparación del OpenAPI generado con [openapi.yaml](openapi.yaml).
5. **Despliegue**, una vez confirmados los temas pendientes.

## Pruebas previstas

`tests/test_gold_api_contract.py` ya cubre el repositorio: modelos, `as_of`, credenciales separadas, caché y ausencia de campos internos. Para el servidor faltan, con un repositorio simulado y sin acceso a R2:

- Cada ruta responde 200 y pasa los parámetros correctos al repositorio.
- Equipo, partido y competición inexistentes responden 404.
- Fechas, números y `standing_type` inválidos responden 422, igual que un rango de fechas invertido.
- Un fallo de almacenamiento responde 503 y uno interno 500, sin filtrar detalles.
- `standing_type=ALL` devuelve los tres tipos.
- Solicitudes simultáneas no corrompen el caché.
- El esquema generado coincide con `openapi.yaml`.

Cuando el servidor exista, FastAPI pasará a generar el contrato y `openapi.yaml` deberá actualizarse desde ahí.

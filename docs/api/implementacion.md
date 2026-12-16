# Implementación de la API

Cómo está armado el servidor HTTP y por qué. Para ejecutarlo o publicarlo, ver [despliegue.md](despliegue.md).

## Arquitectura

```text
Cliente ──HTTP──> api/main.py ──> GoldRepository ──> Tablas Delta Gold en R2
                                                     (las escribe el pipeline)
```

| Pieza | Responsabilidad |
| --- | --- |
| `api/models.py` | Modelos de respuesta inmutables, que rechazan campos no declarados |
| `api/gold_repository.py` | Leer Gold, filtrar, ordenar, resolver `as_of` y mantener el caché |
| `api/main.py` | Rutas, token, validación de parámetros, errores y `/health` |

El servidor no contiene lógica de datos: cada ruta valida los parámetros, llama a un método del repositorio y devuelve su respuesta.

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

El servidor agrega dos comportamientos que el repositorio no tiene: responde 404 si la competición de la ruta no existe (lo comprueba con `list_competitions`) y traduce `standing_type=ALL` a una consulta sin ese filtro.

## Caché y concurrencia

El repositorio guarda en memoria hasta 12 tablas y las descarta cuando cambian las versiones Delta registradas en `pipeline_freshness`. El servidor revisa esas versiones como máximo una vez por minuto, así que un dato nuevo puede tardar hasta un minuto en aparecer. Usado directamente, sin el servidor, el repositorio las revisa en cada lectura.

FastAPI atiende las solicitudes en varios hilos que comparten el caché. Un bloqueo evita que dos hilos lo modifiquen a la vez o descarguen la misma tabla dos veces.

Medición del 16/12/2026 en un contenedor local con los límites del plan gratuito de Render (512 MB y 0,1 CPU), leyendo Gold desde R2:

| Medida | Resultado |
| --- | --- |
| Arranque | 8 s |
| Primera lectura de cada tabla | 1,7 a 3,7 s |
| Consulta con datos en caché | Menos de 0,3 s |
| `/matches` completo, comprimido con gzip | 18 KB (460 KB sin comprimir) |
| Memoria | 106 MB |

Son mediciones únicas; en Render los tiempos pueden variar.

## Errores

| Excepción | Respuesta |
| --- | --- |
| `GoldEntityNotFoundError` | 404 |
| Token ausente o incorrecto | 401 |
| Validación de parámetros en el servidor | 422 |
| `GoldDataUnavailableError`: falla la lectura o Gold no está publicada | 503 |
| Cualquier otra, incluido `ValueError` | 500 |

`ValueError` no se traduce a 422 porque el repositorio también lo usa para inconsistencias de datos, y los errores de validación de Pydantic son un tipo de `ValueError`. Por eso el servidor valida todo antes de llamar al repositorio. El detalle de los errores 500 y 503 queda solo en los logs.

## Decisiones

| Decisión | Motivo |
| --- | --- |
| FastAPI con Uvicorn | Usa los modelos Pydantic del proyecto y genera Swagger UI |
| Solo lectura, con clave propia | El pipeline es el único que escribe en Gold |
| Variables de entorno en el despliegue | `config.conf` no se versiona y contiene las claves de escritura |
| Un solo token compartido | Alcanza para un proyecto sin usuarios propios y se cambia con una variable |
| Sin token, la API no arranca en el despliegue | Evita publicarla abierta por un olvido |
| Prefijo `/v1` | Permite cambiar el contrato sin romper a los clientes existentes |
| Datos oficiales y calculados separados | Pueden diferir por momentos; el cliente debe saber cuál está usando |
| 404 para una competición de la ruta, lista vacía para un filtro | Distingue un recurso que no existe de una búsqueda sin resultados |
| Sin paginación en v1 | Son 524 partidos por temporada; alcanza con filtros y gzip |
| No exponer `dq_results` ni `standings_reconciliation` | Son controles internos del pipeline |

### Pendientes

- **Límite de solicitudes:** el token controla quién entra, pero no cuántas consultas hace.
- **Uso público de los datos:** revisar las condiciones de football-data.org.

## Pruebas

- `tests/test_gold_api_contract.py`: modelos, `as_of`, credenciales separadas, caché y ausencia de campos internos.
- `tests/test_api_http.py`: rutas, token, parámetros, errores, variables de entorno, caché con varios hilos y coincidencia entre [openapi.yaml](openapi.yaml) y el servidor.

Ninguna accede a R2. Si se agrega o cambia un endpoint sin actualizar `openapi.yaml`, la prueba del contrato falla.

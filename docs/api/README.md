# API de fútbol (capa Gold)

API HTTP de solo lectura para consultar competiciones, equipos, partidos, estadísticas, posiciones y goleadores de la Premier League (`PL`) y la Champions League (`CL`), temporada 2026-27. Los datos salen de las tablas Gold que publica el pipeline; la API nunca llama a football-data.org ni lee Bronze o Silver.

> **Estado:** implementada y publicada en Render.

## Documentos

| Documento | Para qué sirve |
| --- | --- |
| [endpoints.md](endpoints.md) | Parámetros, respuestas y ejemplos de cada endpoint |
| [modelos.md](modelos.md) | Significado, tipo y nulabilidad de cada campo |
| [openapi.yaml](openapi.yaml) | Contrato OpenAPI 3.1, para Swagger UI, Postman o generar clientes |
| [despliegue.md](despliegue.md) | Cómo ejecutarla en la PC y publicarla en Render |
| [implementacion.md](implementacion.md) | Arquitectura, caché, errores y decisiones |

## Endpoints

URL base en desarrollo: `http://localhost:8000/v1`. Todos los endpoints usan `GET` y devuelven JSON.

| Ruta | Devuelve | `source` |
| --- | --- | --- |
| `/competitions` | Competiciones de la temporada | `gold` |
| `/teams` | Equipos, con las competiciones que juegan | `gold` |
| `/teams/{team_id}` | Un equipo | `gold` |
| `/matches` | Partidos, con filtros | `gold` |
| `/matches/{match_id}` | Un partido | `gold` |
| `/competitions/{code}/team-stats` | Estadísticas calculadas por el pipeline | `calculated` |
| `/competitions/{code}/standings` | Tabla de posiciones oficial | `official` |
| `/competitions/{code}/scorers` | Goleadores oficiales | `official` |
| `/meta/freshness` | Última actualización de cada tabla Gold | `gold` |

Además, `/health` (sin `/v1`) indica si el servidor está en pie, sin consultar el almacenamiento, y `/docs` permite probar los endpoints desde el navegador.

Ejemplo, los partidos terminados de la Premier League:

```bash
curl -H "Authorization: Bearer TU_TOKEN" "http://localhost:8000/v1/matches?competition_code=PL&status=FINISHED"
```

## Autenticación

Todas las rutas `/v1` piden un token, que se envía en el encabezado `Authorization`:

```text
Authorization: Bearer TU_TOKEN
```

- Sin token, o con uno incorrecto, la respuesta es `401`.
- El token no se acepta como parámetro de la URL, porque quedaría guardado en historiales y logs.
- `/health` y `/docs` son públicos. En `/docs`, el botón **Authorize** permite cargar el token para probar los endpoints.
- En la PC, si no se define `GOLD_API_TOKEN`, la API no pide token.

Desde Python:

```python
import requests

respuesta = requests.get(
    "http://localhost:8000/v1/competitions/PL/standings",
    headers={"Authorization": "Bearer TU_TOKEN"},
    timeout=90,
)
respuesta.raise_for_status()
print(respuesta.json()["items"][0])
```

El token es único y compartido. No hay que incluirlo en el código ni en una página web pública, donde cualquiera podría verlo.

## Convenciones

### Formato de respuesta

Las listas vienen en `items`. Los endpoints de un solo elemento usan `team` o `match`.

```json
{
  "source": "gold",
  "data_as_of": "2026-12-16T17:34:03.393234Z",
  "items": []
}
```

- **`source`** indica el origen: `gold` (dimensiones, partidos y frescura), `calculated` (calculado por el pipeline a partir de los partidos) u `official` (publicado por football-data.org).
- **`data_as_of`** indica a qué momento corresponden los datos, pero su significado depende del endpoint:

| Endpoints | `data_as_of` es |
| --- | --- |
| Competiciones, equipos, partidos, frescura | Cuándo se cargó la tabla en Gold |
| `team-stats` | La última modificación, según la fuente, de los partidos usados en el cálculo |
| `standings`, `scorers` | Cuándo se vio por primera vez esa versión de la tabla |

En `standings` y `scorers`, un `data_as_of` de hace varios días no significa que el dato esté vencido: puede que la tabla no haya cambiado. `last_seen_utc`, en cada fila, dice cuándo se confirmó por última vez.

### Fechas

- Todas las respuestas usan UTC. Argentina es UTC-3.
- Los parámetros de fecha aceptan ISO 8601. Si no incluyen zona horaria, se toman como UTC.
- Una fecha sin hora equivale a las 00:00. `date_to=2026-12-14` **no** incluye los partidos de ese día; hay que usar `date_to=2026-12-14T23:59:59Z`.
- En una URL, el `+` de una zona horaria se escribe `%2B`. Es más simple usar `Z`.

### Temporada y códigos

- `season` es el año de inicio: `2026` es la temporada 2026-27. Si se omite, se usa la configurada en el pipeline.
- `standing_type` va en mayúsculas. Los códigos de competición y los valores de `status` y `stage` no distinguen mayúsculas de minúsculas.

### Nulos y listas vacías

Los campos sin dato se envían como `null`, no se omiten. Un filtro sin coincidencias devuelve `200` con `items: []` y `data_as_of: null`.

## Errores

```json
{
  "error": {
    "code": "not_found",
    "message": "No existe el equipo 999999999."
  }
}
```

| HTTP | `code` | Cuándo ocurre |
| --- | --- | --- |
| 401 | `unauthorized` | Falta el token o es incorrecto |
| 404 | `not_found` | No existe el equipo o partido en esa temporada, la competición de la ruta o la ruta misma |
| 405 | `method_not_allowed` | Se usó un método distinto de `GET` |
| 422 | `invalid_parameter` | Un parámetro tiene formato inválido, o `date_from` es posterior a `date_to` |
| 500 | `internal_error` | Error inesperado o inconsistencia en los datos |
| 503 | `data_unavailable` | No se puede leer el almacenamiento o Gold aún no está publicada |

Los mensajes de 500 y 503 son genéricos: no incluyen rutas, credenciales ni detalles internos.

## Límites conocidos

- **Los datos no son en vivo.** El horario definido para el pipeline es de dos corridas diarias, a las 00:00 y 12:00 de Argentina. `/meta/freshness` muestra la última corrida exitosa.
- **No hay paginación.** `/matches` sin filtros devuelve los 524 partidos (unos 460 KB).
- **El historial es corto.** `as_of` solo puede consultar versiones capturadas por el pipeline; la primera es del 16/12/2026.
- **Solo hay fase de liga.** Gold no contiene todavía partidos de eliminación directa de la Champions.

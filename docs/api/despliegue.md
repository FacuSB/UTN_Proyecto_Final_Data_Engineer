# Ejecutar y desplegar la API

## Antes de empezar: clave de solo lectura

La API usa una clave distinta de la del pipeline.

1. En Cloudflare, entrar a **R2 → Manage API tokens** y crear un token con permiso **Object Read only**, limitado al bucket del proyecto.
2. Guardar el **Access Key ID** y el **Secret Access Key**. El segundo se muestra una sola vez.

El permiso abarca todo el bucket, incluidas Bronze y Silver. El límite a Gold lo impone el código de la API.

## Ejecutar en la PC

1. Completar `[gold_api_readonly]` en `config/config.conf` con la clave anterior. El endpoint, el bucket y la temporada se toman de las secciones que ya usa el pipeline.
2. Instalar las dependencias y levantar el servidor:

   ```powershell
   .\.venv\Scripts\python.exe -m pip install -r requirements.txt
   .\.venv\Scripts\python.exe -m uvicorn api.main:app --reload
   ```

3. Abrir `http://localhost:8000/docs` para probar los endpoints desde el navegador.

En la PC el token es opcional. Para probar con él, definir `$env:GOLD_API_TOKEN` antes de levantar el servidor.

## Desplegar en Render

El archivo `render.yaml` define el servicio: plan gratuito, Python 3.13, comandos de instalación y arranque, y control de salud en `/health`. Instala `requirements-api.txt`, que deja afuera Prefect y las notebooks.

1. Subir la rama a GitHub.
2. En Render, elegir **New → Blueprint**, conectar el repositorio y seleccionar la rama que contiene `render.yaml`.
3. Completar las variables que pide el panel:

   | Variable | Valor |
   | --- | --- |
   | `GOLD_API_ENDPOINT_URL` | Endpoint S3 de R2, `https://<account_id>.r2.cloudflarestorage.com`, sin el nombre del bucket |
   | `GOLD_API_BUCKET` | Nombre del bucket |
   | `GOLD_API_ACCESS_KEY` | Access Key ID **de solo lectura** |
   | `GOLD_API_SECRET_KEY` | Secret Access Key **de solo lectura** |

4. Confirmar y esperar a que termine la instalación.
5. Verificar, con la URL que asigna Render:
   - `/health` responde `{"status":"ok"}`.
   - `/v1/competitions` sin token responde 401.
   - En `/docs`, después de cargar el token con **Authorize**, `/v1/competitions` devuelve `CL` y `PL`. Esto confirma que la API puede leer R2.

### Token de acceso

Render genera `GOLD_API_TOKEN` al crear el servicio desde el Blueprint; se puede ver en **Environment**. Si el servicio se creó a mano, hay que agregar la variable con un valor propio de al menos 32 caracteres:

```powershell
.\.venv\Scripts\python.exe -c "import secrets; print(secrets.token_urlsafe(32))"
```

Sin esta variable, la API no arranca en Render: es preferible que falle el despliegue a que quede abierta. Para cambiar el token, reemplazar el valor y volver a desplegar; el anterior deja de funcionar.

### Otras variables

`GOLD_API_SEASON` y `GOLD_API_ROOT_PREFIX` ya tienen valor en `render.yaml`. Al cambiar de temporada hay que actualizar `GOLD_API_SEASON`.

Si está definida alguna variable `GOLD_API_*`, la API usa solo esas variables e ignora `config.conf`.

### Límites del plan gratuito

Según la [documentación de Render](https://render.com/docs/free), consultada el 16/12/2026:

- El servicio se apaga tras 15 minutos sin uso y tarda cerca de un minuto en volver. Antes de una demostración conviene abrir la URL con anticipación.
- Incluye 750 horas y 5 GB de tráfico por mes. Al superar el tráfico se cobra el excedente o, si no hay un medio de pago cargado, se suspende el servicio hasta el mes siguiente.

### Problemas frecuentes

| Síntoma | Causa probable |
| --- | --- |
| El despliegue falla con `Faltan variables de entorno` | Falta completar alguna variable en el panel |
| El despliegue falla con `Falta la variable de entorno GOLD_API_TOKEN` | No se cargó el token |
| Todo `/v1/...` responde 401 | Falta el encabezado, o el token no coincide con el de Render |
| Falla con `no debe incluir el bucket` | El endpoint se copió con el nombre del bucket al final |
| `/health` funciona, pero `/v1/...` responde 503 | Clave, bucket o prefijo incorrectos. El detalle está en los logs de Render |
| La primera consulta tarda mucho | El servicio estaba apagado |

## Antes de difundir la URL

La API no limita la cantidad de solicitudes de quien tiene el token. Además, hay que revisar si las condiciones de football-data.org permiten redistribuir sus datos.

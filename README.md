# Proyecto Integrador: análisis de fútbol

Proyecto académico para construir un pipeline de datos de fútbol con información de [football-data.org](https://www.football-data.org/), Delta Lake y MinIO. El alcance inicial se centra en la temporada 2026-27 de la UEFA Champions League y la Premier League.

El proyecto utiliza una arquitectura medallion:

- **Bronze:** conservar los datos recibidos de la fuente y su contexto de extracción.
- **Silver:** normalizar, limpiar y validar los datos.
- **Gold:** preparar tablas y métricas para análisis y visualizaciones.

> **Estado actual:** están preparados el entorno, la exploración de la API y la configuración inicial de MinIO. La ingesta Bronze y las capas Silver y Gold todavía no están implementadas.

## Alcance del proyecto

La fuente inicial es la API v4 de football-data.org. La exploración verifica qué recursos están disponibles para las credenciales y el plan de la cuenta antes de diseñar la ingesta.

El diseño previsto contempla:

1. Una carga inicial completa de los datos disponibles para la temporada 2026-27 de Champions League y Premier League.
2. Consultas posteriores para detectar partidos nuevos o actualizados y mantener los datos al día.
3. La conservación de la respuesta de origen en Bronze y su transformación en Silver y Gold.
4. La escritura de tablas Delta en el bucket de MinIO.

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

Los datos y las tablas del proyecto se alojarán en un bucket de MinIO, bajo el prefijo raíz `Facundo Blanco/`. La organización lógica prevista es:

```text
<bucket>/
└── Facundo Blanco/
    ├── bronze/
    │   └── football_data/
    ├── silver/
    ├── gold/
    └── _state/
```

Los nombres anteriores son prefijos de objetos, no directorios locales. Las tablas Delta se crearán cuando se escriban datos: cada tabla tendrá su log transaccional `_delta_log` y sus archivos de datos. No es necesario crear tablas Delta vacías solo para representar las capas.

La notebook `00_preparar_estructura_minio.ipynb` puede crear marcadores de cero bytes para que los prefijos vacíos sean visibles en algunos exploradores de MinIO. Es una operación distinta de crear una tabla Delta; no elimina objetos existentes.

## Estructura del repositorio

```text
.
├── api/
│   └── __init__.py
├── config/
│   └── config.example.conf
├── notebooks/
│   ├── 00_exploracion_api.ipynb
│   └── 00_preparar_estructura_minio.ipynb
├── utils/
│   └── __init__.py
├── .gitignore
├── requirements.txt
└── README.md
```

- `api/`: paquete reservado para el cliente y las funciones de extracción.
- `config/`: plantilla de configuración. El archivo local `config.conf` contiene credenciales y no debe versionarse.
- `notebooks/`: exploraciones y tareas interactivas del proyecto.
- `utils/`: paquete reservado para utilidades compartidas.
- `requirements.txt`: dependencias de Python.

## Requisitos

- Windows y Python 3.13.x (versión utilizada durante la preparación del entorno).
- Una cuenta y un token de football-data.org con acceso a las competiciones que se quieran consultar.
- Un bucket de MinIO y credenciales con permisos de lectura y escritura.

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
- `minio`: acceso al servicio MinIO.
- `ipykernel`: ejecución de notebooks con el entorno virtual.

En VS Code, seleccioná `.venv` como intérprete de Python y como kernel de las notebooks.

## Configuración

1. Crear la configuración local a partir de la plantilla:

   ```powershell
   Copy-Item config\config.example.conf config\config.conf
   ```

2. Completar en `config\config.conf` el token de football-data.org y los datos de conexión de MinIO.
3. Mantener el archivo `config.conf` fuera de Git. Está incluido en `.gitignore`.

La notebook de exploración también permite proporcionar el token mediante la variable de entorno `FOOTBALL_DATA_TOKEN`; opcionalmente, la URL base puede definirse con `FOOTBALL_DATA_BASE_URL`.

 La conexión a MinIO debe usar HTTPS cuando esté disponible; no transmitas credenciales por HTTP en redes no confiables.

La plantilla incluye parámetros de competición y temporada, además de una ventana de fechas de referencia. Los parámetros de ventana se utilizarán cuando se implemente la ingesta incremental.

## Notebooks disponibles

### `00_exploracion_api.ipynb`

Permite comprobar el acceso a la API y explorar competiciones, partidos, posiciones, equipos y consultas opcionales como goleadores. Las consultas se ejecutan manualmente y la notebook no persiste los datos. Revisá los límites de llamadas de tu plan antes de ejecutar las celdas. El token se lee desde la variable de entorno o desde `config/config.conf` y no debe imprimirse ni compartirse.

### `00_preparar_estructura_minio.ipynb`

Comprueba la configuración y el acceso al bucket, y puede crear marcadores para los prefijos iniciales del proyecto. No crea tablas Delta ni borra objetos.

## Plan de trabajo

1. Implementar la carga inicial Bronze de Champions League y Premier League.
2. Definir y probar la estrategia de actualización diaria, evitando duplicados y conservando los cambios.
3. Implementar transformaciones, controles de calidad y tablas Silver.
4. Construir tablas Gold y análisis para responder las preguntas del trabajo integrador.
5. Automatizar la ejecución periódica después de validar la ingesta manual.

La lógica incremental deberá considerar los filtros que realmente admita la API. Si no es posible pedir directamente los registros modificados desde una fecha, se consultarán las ventanas o recursos necesarios y se compararán los IDs y campos de actualización antes de escribir en Delta.

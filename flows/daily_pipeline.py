import argparse
import os
import uuid
from pathlib import Path
from unittest.mock import patch

import nbformat
from nbclient import NotebookClient
from prefect import flow, task
from prefect.blocks.system import Secret
from prefect.runtime import flow_run
from prefect.schedules import Cron


PROJECT_ROOT = Path(__file__).resolve().parents[1]
NOTEBOOKS_DIR = PROJECT_ROOT / "notebooks"
CONFIG_PATH = PROJECT_ROOT / "config" / "config.conf"
CONFIG_SECRET_BLOCK = "football-pipeline-config"
NOTEBOOK_TIMEOUT_SECONDS = 1800
DAILY_CRON = "0 0,12 * * *"
TIMEZONE = "America/Argentina/Buenos_Aires"


def ensure_config():
    """Usa config.conf si existe; en la nube lo genera desde un bloque Secret."""
    if CONFIG_PATH.is_file():
        return

    try:
        content = Secret.load(CONFIG_SECRET_BLOCK).get()
    except ValueError as error:
        raise RuntimeError(
            f"No existe {CONFIG_PATH} ni se pudo leer el bloque Secret "
            f"{CONFIG_SECRET_BLOCK!r}. Crealo con: "
            "python -m flows.deploy_cloud --guardar-config"
        ) from error

    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(CONFIG_PATH, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as config_file:
        config_file.write(content)
    print("Configuración generada desde Prefect; credenciales ocultas.")


def execute_notebook(notebook_name, environment):
    notebook_path = NOTEBOOKS_DIR / notebook_name
    if not notebook_path.is_file():
        raise FileNotFoundError(f"No se encontró la notebook: {notebook_path}")

    notebook = nbformat.read(notebook_path, as_version=4)
    with patch.dict(os.environ, environment):
        NotebookClient(
            notebook,
            timeout=NOTEBOOK_TIMEOUT_SECONDS,
            kernel_name="python3",
        ).execute(cwd=str(PROJECT_ROOT))


@task(name="ingesta-bronze-incremental")
def ingest_bronze_incremental():
    print("Ejecutando ingesta incremental de Bronze.")
    execute_notebook(
        "01_ingesta_bronze.ipynb",
        {"BRONZE_MODE": "incremental", "BRONZE_CONFIRM": "true"},
    )
    print("Ingesta Bronze finalizada correctamente.")


@task(name="carga-silver-incremental")
def load_silver_incremental():
    print("Ejecutando carga incremental de Silver.")
    execute_notebook(
        "02_carga_silver_incremental.ipynb",
        {"SILVER_CONFIRM": "true"},
    )
    print("Carga Silver finalizada correctamente.")


@task(name="carga-gold-incremental")
def load_gold_incremental(run_id):
    print("Ejecutando carga incremental de Gold.")
    execute_notebook(
        "03_carga_gold_incremental.ipynb",
        {"GOLD_CONFIRM": "true", "GOLD_RUN_ID": str(run_id)},
    )
    print("Carga Gold finalizada correctamente.")


@flow(name="football-daily-pipeline", log_prints=True)
def daily_pipeline():
    ensure_config()
    ingest_bronze_incremental()
    load_silver_incremental()
    load_gold_incremental(str(flow_run.id or uuid.uuid4().hex))


def main():
    parser = argparse.ArgumentParser(
        description="Ejecuta o sirve el pipeline diario de Bronze a Gold."
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Publica el flow para ejecutarse a las 00:00 y 12:00 de Argentina.",
    )
    args = parser.parse_args()

    if args.serve:
        daily_pipeline.serve(
            name="football-daily-pipeline",
            schedule=Cron(DAILY_CRON, timezone=TIMEZONE),
            limit=1,
        )
    else:
        daily_pipeline()


if __name__ == "__main__":
    main()

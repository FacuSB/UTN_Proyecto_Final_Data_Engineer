"""Publica el pipeline en un work pool administrado de Prefect Cloud."""

import argparse
import configparser
import io

from prefect import flow
from prefect.blocks.system import Secret
from prefect.schedules import Cron
from prefect.settings import get_current_settings

from flows.daily_pipeline import (
    CONFIG_PATH,
    CONFIG_SECRET_BLOCK,
    DAILY_CRON,
    PROJECT_ROOT,
    TIMEZONE,
)


REPOSITORY_URL = "https://github.com/FacuSB/UTN_Proyecto_Final_Data_Engineer.git"
ENTRYPOINT = "flows/daily_pipeline.py:daily_pipeline"
DEPLOYMENT_NAME = "football-daily-pipeline"
WORK_POOL_NAME = "football-managed"
# Los work pools administrados solo aceptan ciertas etiquetas, no versiones exactas.
IMAGE = "prefecthq/prefect:3-python3.13"
# gold_api_readonly queda afuera: el pipeline no necesita esas credenciales.
CONFIG_SECTIONS = ("football_data", "minio", "pipeline", "gold")
REQUIRED_OPTIONS = {
    "football_data": ("token",),
    "minio": ("endpoint_url", "bucket", "root_prefix", "access_key", "secret_key"),
    "pipeline": (),
}


def require_prefect_cloud():
    settings = get_current_settings()
    api_url = str(settings.api.url or "")
    if not api_url.startswith(str(settings.cloud.api_url)):
        raise SystemExit(
            "Prefect no está conectado a Prefect Cloud. Quitá PREFECT_API_URL de esta "
            "terminal si apunta al servidor local y ejecutá: prefect cloud login"
        )


def build_cloud_config(config_path=CONFIG_PATH):
    """Valida config.conf y devuelve solo las secciones que usa el pipeline."""
    config = configparser.ConfigParser()
    if not config.read(config_path, encoding="utf-8"):
        raise SystemExit(f"No se encontró {config_path}.")

    missing = [
        f"{section}.{option}"
        for section, options in REQUIRED_OPTIONS.items()
        for option in options
        if not config.get(section, option, fallback="").strip()
    ]
    missing += [section for section in REQUIRED_OPTIONS if section not in config]
    if missing:
        raise SystemExit(f"Falta completar en config.conf: {', '.join(missing)}.")

    endpoint = config["minio"]["endpoint_url"].strip().lower()
    if not endpoint.startswith("https://") or not config["minio"].getboolean(
        "secure", fallback=False
    ):
        raise SystemExit(
            "Para ejecutar en la nube, minio.endpoint_url debe usar https:// "
            "y minio.secure debe ser true."
        )

    for section in config.sections():
        if section not in CONFIG_SECTIONS:
            config.remove_section(section)
    output = io.StringIO()
    config.write(output)
    return output.getvalue()


def save_config_secret():
    Secret(value=build_cloud_config()).save(CONFIG_SECRET_BLOCK, overwrite=True)
    print(f"Configuración guardada en el bloque Secret {CONFIG_SECRET_BLOCK!r}.")


def cloud_packages(requirements_path=PROJECT_ROOT / "requirements.txt"):
    """Dependencias a instalar en cada corrida; Prefect ya viene en la imagen."""
    lines = requirements_path.read_text(encoding="utf-8").splitlines()
    packages = [line.strip() for line in lines]
    return [
        package
        for package in packages
        if package and not package.startswith(("#", "prefect=="))
    ]


def deploy(paused=True):
    flow.from_source(source=REPOSITORY_URL, entrypoint=ENTRYPOINT).deploy(
        name=DEPLOYMENT_NAME,
        work_pool_name=WORK_POOL_NAME,
        schedule=Cron(DAILY_CRON, timezone=TIMEZONE, active=not paused),
        concurrency_limit=1,
        job_variables={"image": IMAGE, "pip_packages": cloud_packages()},
    )
    print("Horario pausado." if paused else "Horario activo: 00:00 y 12:00 de Argentina.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--guardar-config",
        action="store_true",
        help="Guarda config.conf como bloque Secret en Prefect Cloud.",
    )
    action.add_argument(
        "--desplegar",
        action="store_true",
        help="Publica el deployment con el horario pausado, para probarlo a mano.",
    )
    action.add_argument(
        "--activar",
        action="store_true",
        help="Publica el deployment con el horario activo.",
    )
    args = parser.parse_args()

    require_prefect_cloud()
    if args.guardar_config:
        save_config_secret()
    else:
        deploy(paused=not args.activar)


if __name__ == "__main__":
    main()

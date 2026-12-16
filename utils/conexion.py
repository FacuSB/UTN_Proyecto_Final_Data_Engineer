"""Conexión al data lake (Cloudflare R2 o cualquier servicio compatible con S3).

Todas las notebooks leen la configuración desde aquí: si cambia el proveedor de
almacenamiento, solo hay que editar la sección [minio] de config/config.conf.
"""

import configparser
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote, urlparse


CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "config.conf"
# R2 trata "us-east-1" como alias de su región "auto"; MinIO también la acepta.
REGION = "us-east-1"
REQUIRED_OPTIONS = ("endpoint_url", "bucket", "root_prefix", "access_key", "secret_key")


@dataclass(frozen=True)
class Conexion:
    endpoint_url: str
    bucket: str
    root_prefix: str
    competitions: list[str]
    season: int
    access_key: str = field(repr=False)
    secret_key: str = field(repr=False)
    config: configparser.ConfigParser = field(repr=False)

    @property
    def usa_https(self):
        return self.endpoint_url.lower().startswith("https://")

    @property
    def proveedor(self):
        host = urlparse(self.endpoint_url).hostname or ""
        if host.endswith(".r2.cloudflarestorage.com"):
            return "Cloudflare R2"
        return "almacenamiento compatible con S3"

    @property
    def storage_options(self):
        """Opciones que necesita deltalake para leer y escribir en el bucket."""
        return {
            "AWS_ENDPOINT_URL": self.endpoint_url,
            "AWS_ACCESS_KEY_ID": self.access_key,
            "AWS_SECRET_ACCESS_KEY": self.secret_key,
            "AWS_REGION": REGION,
            "AWS_ALLOW_HTTP": str(not self.usa_https).lower(),
            "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
            "aws_conditional_put": "etag",
        }

    def table_uri(self, relative_path):
        """Convierte 'bronze/football_data/tabla' en su ruta s3:// completa."""
        object_path = quote(f"{self.root_prefix}/{relative_path}".strip("/"), safe="/")
        return f"s3://{self.bucket}/{object_path}"

    def cliente_objetos(self):
        """Cliente para operar con objetos sueltos, fuera de las tablas Delta."""
        from minio import Minio

        return Minio(
            urlparse(self.endpoint_url).netloc,
            access_key=self.access_key,
            secret_key=self.secret_key,
            secure=self.usa_https,
            region=REGION,
        )

    def resumen(self):
        """Describe el destino sin mostrar credenciales ni el endpoint de la cuenta."""
        return (
            f"Almacenamiento: {self.proveedor} ({'HTTPS' if self.usa_https else 'HTTP'})\n"
            f"Destino: s3://{self.bucket}/{self.root_prefix}/\n"
            f"Alcance: {', '.join(self.competitions)} | temporada {self.season}"
        )


def cargar_conexion(config_path=CONFIG_PATH):
    """Lee y valida config.conf. No realiza llamadas remotas."""
    config_path = Path(config_path)
    if not config_path.is_file():
        raise FileNotFoundError(
            f"No existe {config_path}. Crealo a partir de config.example.conf."
        )
    config = configparser.ConfigParser()
    config.read(config_path, encoding="utf-8")
    for section in ("minio", "pipeline"):
        if section not in config:
            raise ValueError(f"Falta la sección [{section}] en config.conf.")

    storage = config["minio"]
    values = {option: storage.get(option, "").strip() for option in REQUIRED_OPTIONS}
    values["endpoint_url"] = values["endpoint_url"].rstrip("/")
    values["root_prefix"] = values["root_prefix"].strip("/")
    missing = [option for option, value in values.items() if not value]
    if missing:
        raise ValueError(f"Falta completar en [minio]: {', '.join(missing)}.")

    endpoint = urlparse(values["endpoint_url"])
    if endpoint.scheme not in ("http", "https") or not endpoint.netloc:
        raise ValueError("minio.endpoint_url debe comenzar con http:// o https://.")
    if endpoint.path:
        raise ValueError("minio.endpoint_url no debe incluir el bucket ni otra ruta.")
    if storage.getboolean("secure", fallback=False) != (endpoint.scheme == "https"):
        raise ValueError("minio.secure debe coincidir con el esquema de endpoint_url.")

    pipeline = config["pipeline"]
    competitions = [
        code.strip().upper()
        for code in pipeline.get("competitions", "CL,PL").split(",")
        if code.strip()
    ]
    if (
        not competitions
        or len(set(competitions)) != len(competitions)
        or any(not code.isalnum() for code in competitions)
    ):
        raise ValueError("pipeline.competitions debe contener códigos válidos y únicos.")

    return Conexion(
        competitions=competitions,
        season=pipeline.getint("season", fallback=2026),
        config=config,
        **values,
    )

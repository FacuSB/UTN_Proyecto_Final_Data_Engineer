import tempfile
import unittest
from pathlib import Path

from utils.conexion import cargar_conexion


CONFIG = """
[minio]
endpoint_url = https://cuenta-prueba.r2.cloudflarestorage.com/
bucket = datalake
root_prefix = /Mi Proyecto/
access_key = clave-prueba
secret_key = secreto-prueba
secure = true
[pipeline]
competitions = cl, PL
season = 2026
"""


class ConexionTests(unittest.TestCase):
    def load(self, content=CONFIG):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.conf"
            path.write_text(content, encoding="utf-8")
            return cargar_conexion(path)

    def test_builds_r2_options_and_table_uri(self):
        conexion = self.load()

        self.assertEqual(conexion.proveedor, "Cloudflare R2")
        self.assertEqual(conexion.competitions, ["CL", "PL"])
        self.assertEqual(conexion.storage_options["AWS_ALLOW_HTTP"], "false")
        self.assertEqual(
            conexion.table_uri("gold/football_data/dim_teams"),
            "s3://datalake/Mi%20Proyecto/gold/football_data/dim_teams",
        )

    def test_http_server_is_still_supported(self):
        content = CONFIG.replace(
            "https://cuenta-prueba.r2.cloudflarestorage.com/", "http://localhost:9000"
        ).replace("secure = true", "secure = false")

        self.assertEqual(self.load(content).storage_options["AWS_ALLOW_HTTP"], "true")

    def test_representations_hide_credentials_and_account(self):
        conexion = self.load()

        self.assertNotIn("cuenta-prueba", conexion.resumen())
        for text in (conexion.resumen(), repr(conexion)):
            self.assertNotIn("clave-prueba", text)
            self.assertNotIn("secreto-prueba", text)

    def test_rejects_invalid_configuration(self):
        cases = {
            "secret_key": CONFIG.replace("secret_key = secreto-prueba", "secret_key ="),
            "secure": CONFIG.replace("secure = true", "secure = false"),
            "bucket": CONFIG.replace("storage.com/", "storage.com/datalake"),
            "competitions": CONFIG.replace("cl, PL", "PL, pl"),
            "pipeline": CONFIG.split("[pipeline]")[0],
        }
        for expected, content in cases.items():
            with self.subTest(expected), self.assertRaisesRegex(ValueError, expected):
                self.load(content)


if __name__ == "__main__":
    unittest.main()

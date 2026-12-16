import tempfile
import re
import unittest
from pathlib import Path
from unittest.mock import patch

import flows.deploy_cloud as deploy_cloud


VALID_CONFIG = """
[football_data]
token = token-prueba
[minio]
endpoint_url = https://cuenta.r2.cloudflarestorage.com
bucket = datalake
root_prefix = proyecto
access_key = clave
secret_key = secreto
secure = true
[pipeline]
competitions = CL,PL
[gold_api_readonly]
access_key = clave-lectura
secret_key = secreto-lectura
"""


class DeployCloudTests(unittest.TestCase):
    def build(self, content):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "config.conf"
            path.write_text(content, encoding="utf-8")
            return deploy_cloud.build_cloud_config(path)

    def test_cloud_config_excludes_readonly_credentials(self):
        result = self.build(VALID_CONFIG)

        self.assertIn("secreto", result)
        self.assertNotIn("gold_api_readonly", result)
        self.assertNotIn("secreto-lectura", result)

    def test_rejects_http_endpoint(self):
        with self.assertRaisesRegex(SystemExit, "https://"):
            self.build(VALID_CONFIG.replace("https://", "http://"))

    def test_rejects_missing_values_without_showing_secrets(self):
        with self.assertRaises(SystemExit) as error:
            self.build(VALID_CONFIG.replace("token = token-prueba", "token ="))

        self.assertIn("football_data.token", str(error.exception))
        self.assertNotIn("secreto", str(error.exception))

    def test_packages_are_pinned_and_exclude_prefect(self):
        packages = deploy_cloud.cloud_packages()

        self.assertTrue(any(item.startswith("deltalake==") for item in packages))
        self.assertFalse(any(item.startswith("prefect") for item in packages))

    def test_image_uses_a_managed_tag_for_the_pinned_prefect_major(self):
        requirements = (deploy_cloud.PROJECT_ROOT / "requirements.txt").read_text()
        # Prefect Cloud rechaza etiquetas con version exacta, como 3.9.6-python3.13.
        tag = re.fullmatch(
            r"prefecthq/prefect:(\d+)-python3\.\d+", deploy_cloud.IMAGE
        )

        self.assertIsNotNone(tag)
        self.assertRegex(requirements, rf"(?m)^prefect=={tag[1]}\.")

    def test_schedule_is_paused_unless_activated(self):
        for paused in (True, False):
            with patch.object(deploy_cloud, "flow") as flow:
                deploy_cloud.deploy(paused=paused)
            arguments = flow.from_source.return_value.deploy.call_args.kwargs
            self.assertEqual(arguments["schedule"].active, not paused)
            self.assertEqual(arguments["concurrency_limit"], 1)


if __name__ == "__main__":
    unittest.main()

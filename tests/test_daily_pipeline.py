import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import flows.daily_pipeline as pipeline


class DailyPipelineTests(unittest.TestCase):
    def setUp(self):
        config_patch = patch.object(pipeline, "ensure_config")
        config_patch.start()
        self.addCleanup(config_patch.stop)

    def test_runs_bronze_then_silver_then_gold(self):
        events = []
        with (
            patch.object(
                pipeline,
                "ingest_bronze_incremental",
                side_effect=lambda: events.append("bronze"),
            ) as bronze,
            patch.object(
                pipeline,
                "load_silver_incremental",
                side_effect=lambda: events.append("silver"),
            ) as silver,
            patch.object(
                pipeline,
                "load_gold_incremental",
                side_effect=lambda run_id: events.append(("gold", run_id)),
            ) as gold,
        ):
            pipeline.daily_pipeline.fn()

        bronze.assert_called_once_with()
        silver.assert_called_once_with()
        gold.assert_called_once()
        self.assertEqual(events[:2], ["bronze", "silver"])
        self.assertEqual(events[2][0], "gold")
        self.assertTrue(events[2][1])

    def test_does_not_run_silver_when_bronze_fails(self):
        with (
            patch.object(
                pipeline,
                "ingest_bronze_incremental",
                side_effect=RuntimeError("Bronze failed"),
            ),
            patch.object(pipeline, "load_silver_incremental") as silver,
            patch.object(pipeline, "load_gold_incremental") as gold,
        ):
            with self.assertRaisesRegex(RuntimeError, "Bronze failed"):
                pipeline.daily_pipeline.fn()

        silver.assert_not_called()
        gold.assert_not_called()

    def test_does_not_run_gold_when_silver_fails(self):
        with (
            patch.object(pipeline, "ingest_bronze_incremental"),
            patch.object(
                pipeline,
                "load_silver_incremental",
                side_effect=RuntimeError("Silver failed"),
            ),
            patch.object(pipeline, "load_gold_incremental") as gold,
        ):
            with self.assertRaisesRegex(RuntimeError, "Silver failed"):
                pipeline.daily_pipeline.fn()

        gold.assert_not_called()

    def test_notebook_environment_is_applied_and_restored(self):
        variable = "BRONZE_MODE"
        previous_value = os.environ.get(variable)

        def verify_environment(*, cwd):
            self.assertEqual(os.environ[variable], "incremental")
            self.assertEqual(cwd, str(pipeline.PROJECT_ROOT))

        with patch.object(pipeline, "NotebookClient") as notebook_client:
            notebook_client.return_value.execute.side_effect = verify_environment
            pipeline.execute_notebook(
                "01_ingesta_bronze.ipynb",
                {variable: "incremental"},
            )

        self.assertEqual(os.environ.get(variable), previous_value)

    def test_gold_notebook_receives_run_id_and_write_confirmation(self):
        with patch.object(pipeline, "execute_notebook") as execute:
            pipeline.load_gold_incremental.fn("run-123")

        execute.assert_called_once_with(
            "03_carga_gold_incremental.ipynb",
            {"GOLD_CONFIRM": "true", "GOLD_RUN_ID": "run-123"},
        )


class EnsureConfigTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.config_path = Path(directory.name) / "config" / "config.conf"
        path_patch = patch.object(pipeline, "CONFIG_PATH", self.config_path)
        path_patch.start()
        self.addCleanup(path_patch.stop)

    def test_keeps_local_config_without_reading_the_secret(self):
        self.config_path.parent.mkdir()
        self.config_path.write_text("local", encoding="utf-8")
        with patch.object(pipeline, "Secret") as secret:
            pipeline.ensure_config()

        secret.load.assert_not_called()
        self.assertEqual(self.config_path.read_text(encoding="utf-8"), "local")

    def test_creates_config_from_the_secret(self):
        with patch.object(pipeline, "Secret") as secret:
            secret.load.return_value.get.return_value = "[minio]\nbucket = ñ\n"
            pipeline.ensure_config()

        secret.load.assert_called_once_with(pipeline.CONFIG_SECRET_BLOCK)
        self.assertEqual(
            self.config_path.read_text(encoding="utf-8"), "[minio]\nbucket = ñ\n"
        )

    def test_explains_how_to_fix_a_missing_secret(self):
        with patch.object(pipeline, "Secret") as secret:
            secret.load.side_effect = ValueError("missing block")
            with self.assertRaisesRegex(RuntimeError, "--guardar-config"):
                pipeline.ensure_config()

        self.assertFalse(self.config_path.exists())


if __name__ == "__main__":
    unittest.main()

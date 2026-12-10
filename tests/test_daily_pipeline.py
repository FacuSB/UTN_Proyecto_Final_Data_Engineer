import os
import unittest
from unittest.mock import patch

import flows.daily_pipeline as pipeline


class DailyPipelineTests(unittest.TestCase):
    def test_runs_bronze_before_silver(self):
        with (
            patch.object(pipeline, "ingest_bronze_incremental") as bronze,
            patch.object(pipeline, "load_silver_incremental") as silver,
        ):
            pipeline.daily_pipeline.fn()

        bronze.assert_called_once_with()
        silver.assert_called_once_with()

    def test_does_not_run_silver_when_bronze_fails(self):
        with (
            patch.object(
                pipeline,
                "ingest_bronze_incremental",
                side_effect=RuntimeError("Bronze failed"),
            ),
            patch.object(pipeline, "load_silver_incremental") as silver,
        ):
            with self.assertRaisesRegex(RuntimeError, "Bronze failed"):
                pipeline.daily_pipeline.fn()

        silver.assert_not_called()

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


if __name__ == "__main__":
    unittest.main()

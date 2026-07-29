"""Testes das configurações compartilhadas pelo pipeline."""

from __future__ import annotations

import unittest

from src.bcb_pipeline.config import PipelineConfig


class PipelineConfigTest(unittest.TestCase):
    """Construção segura dos nomes do Unity Catalog."""

    def test_builds_volume_table_and_checkpoint_paths(self) -> None:
        config = PipelineConfig("workspace")

        self.assertEqual(
            "/Volumes/workspace/bcb_case/landing",
            config.landing_path,
        )
        self.assertEqual(
            "`workspace`.`bcb_case`.`bronze_selic`",
            config.table_name("bronze_selic"),
        )
        self.assertEqual(
            "/Volumes/workspace/bcb_case/landing/_checkpoints/bronze_selic",
            config.checkpoint_path("bronze_selic"),
        )

    def test_accepts_hyphen_in_catalog(self) -> None:
        config = PipelineConfig("catalog-name")

        self.assertEqual(
            "`catalog-name`.`bcb_case`.`bronze_ipca`",
            config.table_name("bronze_ipca"),
        )

    def test_rejects_path_traversal(self) -> None:
        with self.assertRaisesRegex(ValueError, "catálogo inválido"):
            PipelineConfig("../workspace")

    def test_rejects_invalid_table_name(self) -> None:
        config = PipelineConfig("workspace")

        with self.assertRaisesRegex(ValueError, "tabela inválido"):
            config.table_name("bronze.selic")


if __name__ == "__main__":
    unittest.main()

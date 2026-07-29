"""Testes das decisões estruturais da camada Silver."""

from __future__ import annotations

import unittest

from src.bcb_pipeline.silver import build_merge_sql


class SilverMergeTest(unittest.TestCase):
    """Contrato do MERGE idempotente."""

    def test_merge_uses_business_key_and_conditional_update(self) -> None:
        statement = build_merge_sql(
            "`workspace`.`bcb_case`.`silver_selic`",
            "silver_source_11",
        )

        self.assertIn(
            "target.data_referencia = source.data_referencia",
            statement,
        )
        self.assertIn(
            "WHEN MATCHED AND NOT (target.valor <=> source.valor)",
            statement,
        )
        self.assertIn("WHEN NOT MATCHED THEN", statement)

    def test_rejects_unsafe_temporary_view(self) -> None:
        with self.assertRaisesRegex(ValueError, "view temporária inválido"):
            build_merge_sql(
                "`workspace`.`bcb_case`.`silver_selic`",
                "source; DROP TABLE target",
            )


if __name__ == "__main__":
    unittest.main()

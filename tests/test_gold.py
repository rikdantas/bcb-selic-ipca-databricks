"""Testes das regras estruturais da camada Gold."""

from __future__ import annotations

import unittest

from src.bcb_pipeline.gold import (
    build_gold_merge_sql,
    expected_month_count,
    parse_month,
)


class GoldPeriodTest(unittest.TestCase):
    """Validação do período mensal."""

    def test_counts_months_inclusively(self) -> None:
        self.assertEqual(
            60,
            expected_month_count("2020-01-01", "2024-12-01"),
        )

    def test_requires_first_day_of_month(self) -> None:
        with self.assertRaisesRegex(ValueError, "primeiro dia"):
            parse_month("2024-12-31", "mês final")

    def test_rejects_inverted_period(self) -> None:
        with self.assertRaisesRegex(ValueError, "mês inicial"):
            expected_month_count("2024-12-01", "2020-01-01")


class GoldMergeTest(unittest.TestCase):
    """Contrato do MERGE idempotente mensal."""

    def test_uses_month_as_key_and_null_safe_changes(self) -> None:
        statement = build_gold_merge_sql(
            "`workspace`.`bcb_case`.`gold_selic_ipca_mensal`",
            "gold_monthly_source",
        )

        self.assertIn(
            "target.mes_referencia = source.mes_referencia",
            statement,
        )
        self.assertIn(
            "NOT (target.juro_real_mes_pct <=> source.juro_real_mes_pct)",
            statement,
        )
        self.assertIn("WHEN NOT MATCHED THEN", statement)


if __name__ == "__main__":
    unittest.main()

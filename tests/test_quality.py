"""Testes das mensagens e limites das regras de qualidade."""

from __future__ import annotations

import unittest

from src.bcb_pipeline.config import SERIES_CONFIGS
from src.bcb_pipeline.quality import build_violation_message


class QualityMessageTest(unittest.TestCase):
    """Mensagens úteis para diagnóstico no Workflow."""

    def test_includes_rule_count_and_sample(self) -> None:
        message = build_violation_message(
            "silver_11_faixa_plausivel",
            2,
            ['{"valor":-1}', '{"valor":10}'],
        )

        self.assertIn("silver_11_faixa_plausivel", message)
        self.assertIn("2 registro(s)", message)
        self.assertIn('{"valor":-1}', message)


class PlausibleRangeConfigTest(unittest.TestCase):
    """Faixas amplas, usadas como alarme e não como regra econômica rígida."""

    def test_selic_and_ipca_ranges_are_explicit(self) -> None:
        selic, ipca = SERIES_CONFIGS

        self.assertEqual(("0", "5"), (selic.plausible_min, selic.plausible_max))
        self.assertEqual(
            ("-20", "20"),
            (ipca.plausible_min, ipca.plausible_max),
        )


if __name__ == "__main__":
    unittest.main()

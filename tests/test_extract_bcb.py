"""Testes da extração local do SGS/BCB."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import requests

from extract.extract_bcb import (
    SERIES,
    ExtractionError,
    Series,
    build_session,
    extract,
    fetch_series,
    publish_snapshot,
    validate_payload,
)


class PayloadValidationTest(unittest.TestCase):
    """Validação do contrato mínimo da API."""

    def setUp(self) -> None:
        self.series = Series(11, "SELIC diária", "selic.json")

    def test_accepts_expected_payload(self) -> None:
        payload = [{"data": "02/01/2020", "valor": "0.017089"}]

        result = validate_payload(payload, self.series)

        self.assertEqual(payload, result)

    def test_rejects_empty_payload(self) -> None:
        with self.assertRaisesRegex(ExtractionError, "payload vazio"):
            validate_payload([], self.series)

    def test_rejects_missing_field(self) -> None:
        with self.assertRaisesRegex(ExtractionError, "campo 'valor'"):
            validate_payload([{"data": "02/01/2020"}], self.series)


class FetchSeriesTest(unittest.TestCase):
    """Tratamento das respostas HTTP."""

    def setUp(self) -> None:
        self.series = Series(433, "IPCA mensal", "ipca.json")
        self.session = Mock(spec=requests.Session)

    def test_fetches_valid_payload_with_timeout(self) -> None:
        response = Mock()
        response.json.return_value = [{"data": "01/01/2020", "valor": "0.21"}]
        self.session.get.return_value = response

        result = fetch_series(
            self.session,
            self.series,
            "01/01/2020",
            "31/12/2024",
            timeout_seconds=12.5,
        )

        self.assertEqual(1, len(result))
        self.session.get.assert_called_once()
        self.assertEqual(
            12.5,
            self.session.get.call_args.kwargs["timeout"],
        )
        response.raise_for_status.assert_called_once_with()

    def test_wraps_network_error(self) -> None:
        self.session.get.side_effect = requests.Timeout("tempo esgotado")

        with self.assertRaisesRegex(ExtractionError, "falha ao consultar"):
            fetch_series(
                self.session,
                self.series,
                "01/01/2020",
                "31/12/2024",
            )

    def test_rejects_invalid_json(self) -> None:
        response = Mock()
        response.json.side_effect = requests.exceptions.JSONDecodeError(
            "inválido", "", 0
        )
        self.session.get.return_value = response

        with self.assertRaisesRegex(ExtractionError, "JSON inválido"):
            fetch_series(
                self.session,
                self.series,
                "01/01/2020",
                "31/12/2024",
            )


class RetryConfigurationTest(unittest.TestCase):
    """Configuração de retentativas da sessão HTTP."""

    def test_retries_transient_statuses_with_backoff(self) -> None:
        session = build_session(max_retries=3, backoff_factor=0.5)
        retry = session.get_adapter("https://").max_retries

        self.assertEqual(3, retry.total)
        self.assertEqual(0.5, retry.backoff_factor)
        self.assertIn(429, retry.status_forcelist)
        self.assertIn(503, retry.status_forcelist)
        self.assertTrue(retry.respect_retry_after_header)
        session.close()


class SnapshotPublicationTest(unittest.TestCase):
    """Publicação consistente dos dois arquivos."""

    def test_publishes_both_json_files(self) -> None:
        payloads = {
            SERIES[0]: [{"data": "02/01/2020", "valor": "0.017089"}],
            SERIES[1]: [{"data": "01/01/2020", "valor": "0.21"}],
        }
        with tempfile.TemporaryDirectory() as temporary_directory:
            output_root = Path(temporary_directory)

            result = publish_snapshot(payloads, output_root, "execution-test")

            self.assertEqual(output_root / "execution-test", result)
            for series in SERIES:
                output_file = result / series.filename
                self.assertTrue(output_file.is_file())
                with output_file.open(encoding="utf-8") as file:
                    self.assertEqual(payloads[series], json.load(file))
            self.assertFalse(
                any(
                    path.name.startswith(".extract-bcb-")
                    for path in output_root.iterdir()
                )
            )

    def test_rejects_existing_execution_directory(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            output_root = Path(temporary_directory)
            (output_root / "existing").mkdir()

            with self.assertRaisesRegex(ExtractionError, "já existe"):
                publish_snapshot({}, output_root, "existing")


class ExtractionTest(unittest.TestCase):
    """Orquestração local das séries."""

    @patch("extract.extract_bcb.publish_snapshot")
    @patch("extract.extract_bcb.fetch_series")
    @patch("extract.extract_bcb.build_session")
    def test_fetches_both_series_before_publishing(
        self,
        build_session_mock: Mock,
        fetch_series_mock: Mock,
        publish_snapshot_mock: Mock,
    ) -> None:
        session = Mock(spec=requests.Session)
        build_session_mock.return_value = session
        fetch_series_mock.side_effect = [
            [{"data": "02/01/2020", "valor": "0.017089"}],
            [{"data": "01/01/2020", "valor": "0.21"}],
        ]
        publish_snapshot_mock.return_value = Path("data/raw/test")

        result = extract(
            "01/01/2020",
            "31/12/2024",
            Path("data/raw"),
            execution_id="test",
        )

        self.assertEqual(Path("data/raw/test"), result)
        self.assertEqual(2, fetch_series_mock.call_count)
        publish_snapshot_mock.assert_called_once()
        session.close.assert_called_once_with()

    def test_rejects_inverted_period(self) -> None:
        with self.assertRaisesRegex(ExtractionError, "data inicial"):
            extract("31/12/2024", "01/01/2020", Path("data/raw"))


if __name__ == "__main__":
    unittest.main()

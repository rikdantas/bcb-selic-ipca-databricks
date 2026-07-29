"""Extrai séries do SGS/BCB e publica snapshots JSON localmente."""

from __future__ import annotations

import argparse
import json
import logging
import shutil
import sys
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE_URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{series_id}/dados"
DEFAULT_START_DATE = "01/01/2020"
DEFAULT_END_DATE = "31/12/2024"
DEFAULT_OUTPUT_DIR = Path("data/raw")
DEFAULT_TIMEOUT_SECONDS = 30.0
DEFAULT_MAX_RETRIES = 4
DEFAULT_BACKOFF_FACTOR = 1.0

LOGGER = logging.getLogger("extract_bcb")


class ExtractionError(RuntimeError):
    """Erro esperado durante a extração ou validação dos dados."""


@dataclass(frozen=True)
class Series:
    """Configuração de uma série do SGS."""

    series_id: int
    name: str
    filename: str


SERIES = (
    Series(series_id=11, name="SELIC diária", filename="selic.json"),
    Series(series_id=433, name="IPCA mensal", filename="ipca.json"),
)


def parse_bcb_date(value: str) -> datetime:
    """Converte uma data no formato exigido pela API do BCB."""
    try:
        return datetime.strptime(value, "%d/%m/%Y")
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            f"data inválida: {value!r}; use o formato dd/mm/aaaa"
        ) from error


def build_session(
    max_retries: int = DEFAULT_MAX_RETRIES,
    backoff_factor: float = DEFAULT_BACKOFF_FACTOR,
) -> requests.Session:
    """Cria uma sessão HTTP com retry para falhas transitórias."""
    retry = Retry(
        total=max_retries,
        connect=max_retries,
        read=max_retries,
        status=max_retries,
        backoff_factor=backoff_factor,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("https://", adapter)
    return session


def validate_payload(payload: object, series: Series) -> list[dict[str, str]]:
    """Valida a estrutura mínima do payload retornado pelo SGS."""
    if not isinstance(payload, list) or not payload:
        raise ExtractionError(
            f"{series.name} (série {series.series_id}) retornou payload vazio "
            "ou fora do formato esperado"
        )

    validated: list[dict[str, str]] = []
    for index, record in enumerate(payload):
        if not isinstance(record, dict):
            raise ExtractionError(
                f"{series.name}: registro {index} não é um objeto JSON"
            )

        date_value = record.get("data")
        rate_value = record.get("valor")
        if not isinstance(date_value, str) or not date_value.strip():
            raise ExtractionError(
                f"{series.name}: registro {index} sem campo 'data' válido"
            )
        if not isinstance(rate_value, str) or not rate_value.strip():
            raise ExtractionError(
                f"{series.name}: registro {index} sem campo 'valor' válido"
            )

        validated.append({"data": date_value, "valor": rate_value})

    return validated


def fetch_series(
    session: requests.Session,
    series: Series,
    start_date: str,
    end_date: str,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
) -> list[dict[str, str]]:
    """Baixa e valida uma série do SGS."""
    url = BASE_URL.format(series_id=series.series_id)
    params = {
        "formato": "json",
        "dataInicial": start_date,
        "dataFinal": end_date,
    }
    LOGGER.info(
        "Extraindo %s (série %s), de %s a %s",
        series.name,
        series.series_id,
        start_date,
        end_date,
    )

    try:
        response = session.get(url, params=params, timeout=timeout_seconds)
        response.raise_for_status()
    except requests.RequestException as error:
        raise ExtractionError(
            f"falha ao consultar {series.name} (série {series.series_id}): "
            f"{error}"
        ) from error

    try:
        payload = response.json()
    except (requests.exceptions.JSONDecodeError, ValueError) as error:
        raise ExtractionError(
            f"{series.name} (série {series.series_id}) retornou JSON inválido"
        ) from error

    validated = validate_payload(payload, series)
    LOGGER.info("%s: %s registros recebidos", series.name, len(validated))
    return validated


def create_execution_id(now: datetime | None = None) -> str:
    """Cria um identificador UTC ordenável e único para a execução."""
    current_time = now or datetime.now(timezone.utc)
    return current_time.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


def publish_snapshot(
    payloads: dict[Series, list[dict[str, str]]],
    output_root: Path,
    execution_id: str,
) -> Path:
    """Publica os arquivos juntos por meio de uma troca atômica de diretório."""
    output_root.mkdir(parents=True, exist_ok=True)
    final_directory = output_root / execution_id
    if final_directory.exists():
        raise ExtractionError(
            f"diretório da execução já existe: {final_directory}"
        )

    staging_directory = Path(
        tempfile.mkdtemp(prefix=".extract-bcb-", dir=output_root)
    )
    try:
        for series, payload in payloads.items():
            output_file = staging_directory / series.filename
            with output_file.open("w", encoding="utf-8") as file:
                json.dump(payload, file, ensure_ascii=False, indent=2)
                file.write("\n")

        staging_directory.replace(final_directory)
    except OSError as error:
        raise ExtractionError(f"falha ao publicar snapshot: {error}") from error
    finally:
        if staging_directory.exists():
            shutil.rmtree(staging_directory)

    return final_directory


def extract(
    start_date: str,
    end_date: str,
    output_root: Path,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
    backoff_factor: float = DEFAULT_BACKOFF_FACTOR,
    execution_id: str | None = None,
) -> Path:
    """Executa a extração das duas séries e publica um snapshot."""
    start = parse_bcb_date(start_date)
    end = parse_bcb_date(end_date)
    if start > end:
        raise ExtractionError("a data inicial não pode ser posterior à data final")
    if timeout_seconds <= 0:
        raise ExtractionError("o timeout deve ser maior que zero")
    if max_retries < 0:
        raise ExtractionError("o número de retries não pode ser negativo")
    if backoff_factor < 0:
        raise ExtractionError("o fator de backoff não pode ser negativo")

    session = build_session(
        max_retries=max_retries,
        backoff_factor=backoff_factor,
    )
    try:
        payloads = {
            series: fetch_series(
                session=session,
                series=series,
                start_date=start_date,
                end_date=end_date,
                timeout_seconds=timeout_seconds,
            )
            for series in SERIES
        }
    finally:
        session.close()

    snapshot_directory = publish_snapshot(
        payloads=payloads,
        output_root=output_root,
        execution_id=execution_id or create_execution_id(),
    )
    LOGGER.info("Snapshot publicado em %s", snapshot_directory)
    return snapshot_directory


def build_parser() -> argparse.ArgumentParser:
    """Monta a interface de linha de comando."""
    parser = argparse.ArgumentParser(
        description="Extrai as séries SELIC e IPCA do SGS/BCB."
    )
    parser.add_argument(
        "--start-date",
        default=DEFAULT_START_DATE,
        type=lambda value: parse_bcb_date(value).strftime("%d/%m/%Y"),
        help=f"data inicial dd/mm/aaaa (padrão: {DEFAULT_START_DATE})",
    )
    parser.add_argument(
        "--end-date",
        default=DEFAULT_END_DATE,
        type=lambda value: parse_bcb_date(value).strftime("%d/%m/%Y"),
        help=f"data final dd/mm/aaaa (padrão: {DEFAULT_END_DATE})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"diretório raiz de saída (padrão: {DEFAULT_OUTPUT_DIR})",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=DEFAULT_TIMEOUT_SECONDS,
        help=f"timeout HTTP em segundos (padrão: {DEFAULT_TIMEOUT_SECONDS:g})",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=DEFAULT_MAX_RETRIES,
        help=f"retries para falhas transitórias (padrão: {DEFAULT_MAX_RETRIES})",
    )
    parser.add_argument(
        "--backoff-factor",
        type=float,
        default=DEFAULT_BACKOFF_FACTOR,
        help=f"fator do backoff exponencial (padrão: {DEFAULT_BACKOFF_FACTOR:g})",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Ponto de entrada da CLI."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )
    args = build_parser().parse_args(argv)
    try:
        extract(
            start_date=args.start_date,
            end_date=args.end_date,
            output_root=args.output_dir,
            timeout_seconds=args.timeout,
            max_retries=args.max_retries,
            backoff_factor=args.backoff_factor,
        )
    except (ExtractionError, argparse.ArgumentTypeError) as error:
        LOGGER.error("%s", error)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())

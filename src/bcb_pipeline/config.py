"""Configurações e nomes dos objetos do pipeline."""

from __future__ import annotations

import re
from dataclasses import dataclass

IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]*$")


def validate_identifier(value: str, field_name: str) -> str:
    """Valida identificadores usados em objetos e caminhos do Unity Catalog."""
    if not IDENTIFIER_PATTERN.fullmatch(value):
        raise ValueError(
            f"{field_name} inválido: {value!r}; use letras, números, '_' ou '-'"
        )
    return value


@dataclass(frozen=True)
class SeriesConfig:
    """Metadados de uma série processada pelo pipeline."""

    series_id: int
    name: str
    filename: str
    bronze_table: str
    silver_table: str
    plausible_min: str
    plausible_max: str


SERIES_CONFIGS = (
    SeriesConfig(
        series_id=11,
        name="SELIC diária",
        filename="selic.json",
        bronze_table="bronze_selic",
        silver_table="silver_selic",
        plausible_min="0",
        plausible_max="5",
    ),
    SeriesConfig(
        series_id=433,
        name="IPCA mensal",
        filename="ipca.json",
        bronze_table="bronze_ipca",
        silver_table="silver_ipca",
        plausible_min="-20",
        plausible_max="20",
    ),
)


@dataclass(frozen=True)
class PipelineConfig:
    """Localização parametrizável dos objetos no Unity Catalog."""

    catalog: str
    schema: str = "bcb_case"
    volume: str = "landing"

    def __post_init__(self) -> None:
        validate_identifier(self.catalog, "catálogo")
        validate_identifier(self.schema, "schema")
        validate_identifier(self.volume, "Volume")

    @property
    def landing_path(self) -> str:
        """Caminho do Volume que recebe os snapshots."""
        return f"/Volumes/{self.catalog}/{self.schema}/{self.volume}"

    def table_name(self, table: str) -> str:
        """Nome de tabela em três níveis, protegido por delimitadores."""
        validate_identifier(table, "tabela")
        return f"`{self.catalog}`.`{self.schema}`.`{table}`"

    def checkpoint_path(self, table: str) -> str:
        """Checkpoint exclusivo de uma tabela Bronze."""
        validate_identifier(table, "tabela")
        return f"{self.landing_path}/_checkpoints/{table}"

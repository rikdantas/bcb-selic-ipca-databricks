"""Infraestrutura reutilizável para falhas de qualidade de dados."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame


class DataQualityError(RuntimeError):
    """Erro-base que interrompe a camada quando uma regra é violada."""


def build_violation_message(
    rule_name: str,
    violation_count: int,
    samples: list[str],
) -> str:
    """Produz uma mensagem curta, rastreável e útil para logs do Workflow."""
    sample_text = ", ".join(samples) if samples else "sem amostra"
    return (
        f"regra de qualidade '{rule_name}' violada: "
        f"{violation_count} registro(s); amostra: {sample_text}"
    )


def fail_on_condition(
    dataframe: DataFrame,
    invalid_condition: object,
    rule_name: str,
    sample_columns: tuple[str, ...],
    error_type: type[DataQualityError] = DataQualityError,
) -> int:
    """Conta violações e levanta exceção com uma amostra em JSON."""
    from pyspark.sql import functions as F

    invalid_records = dataframe.where(invalid_condition)
    violation_count = invalid_records.count()
    if violation_count == 0:
        return 0

    samples = [
        row["registro"]
        for row in (
            invalid_records.select(
                F.to_json(
                    F.struct(*(F.col(column) for column in sample_columns))
                ).alias("registro")
            )
            .limit(5)
            .collect()
        )
    ]
    raise error_type(
        build_violation_message(
            rule_name=rule_name,
            violation_count=violation_count,
            samples=samples,
        )
    )


def validate_numeric_range(
    dataframe: DataFrame,
    column: str,
    minimum: str,
    maximum: str,
    rule_name: str,
    sample_columns: tuple[str, ...],
    error_type: type[DataQualityError] = DataQualityError,
) -> int:
    """Falha para valores não nulos fora de uma faixa plausível inclusiva."""
    from pyspark.sql import functions as F

    value = F.col(column)
    invalid_condition = value.isNotNull() & (
        (value < F.lit(minimum).cast("decimal(20,10)"))
        | (value > F.lit(maximum).cast("decimal(20,10)"))
    )
    return fail_on_condition(
        dataframe=dataframe,
        invalid_condition=invalid_condition,
        rule_name=rule_name,
        sample_columns=sample_columns,
        error_type=error_type,
    )

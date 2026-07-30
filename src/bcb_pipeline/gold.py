"""Consolidação mensal e métricas analíticas da camada Gold."""

from __future__ import annotations

from datetime import date
from typing import TYPE_CHECKING, Any

from .config import PipelineConfig
from .quality import DataQualityError

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

GOLD_TABLE = "gold_selic_ipca_mensal"
DECIMAL_METRIC_TYPE = "decimal(20,10)"


class GoldQualityError(DataQualityError):
    """Violação de qualidade encontrada antes ou depois do MERGE Gold."""


def parse_month(value: str, field_name: str) -> date:
    """Valida uma data ISO que represente o primeiro dia do mês."""
    try:
        parsed = date.fromisoformat(value)
    except ValueError as error:
        raise ValueError(
            f"{field_name} inválido: {value!r}; use yyyy-mm-01"
        ) from error
    if parsed.day != 1:
        raise ValueError(f"{field_name} deve ser o primeiro dia do mês")
    return parsed


def expected_month_count(start_month: str, end_month: str) -> int:
    """Calcula a quantidade inclusiva de meses do período."""
    start = parse_month(start_month, "mês inicial")
    end = parse_month(end_month, "mês final")
    count = (end.year - start.year) * 12 + end.month - start.month + 1
    if count <= 0:
        raise ValueError("o mês inicial não pode ser posterior ao mês final")
    return count


def build_monthly_inputs(
    spark: SparkSession,
    config: PipelineConfig,
    start_month: str,
    end_month: str,
) -> DataFrame:
    """Agrega SELIC diária e associa o IPCA no mesmo mês."""
    from pyspark.sql import functions as F

    start = F.to_date(F.lit(start_month))
    end = F.to_date(F.lit(end_month))

    selic = (
        spark.table(config.table_name("silver_selic"))
        .withColumn("mes_referencia", F.trunc("data_referencia", "month"))
        .where(F.col("mes_referencia").between(start, end))
        .groupBy("mes_referencia")
        .agg(
            F.avg("valor").alias("selic_media_diaria_pct"),
            (
                F.lit(100.0)
                * (
                    F.exp(
                        F.sum(
                            F.log1p(F.col("valor").cast("double") / F.lit(100.0))
                        )
                    )
                    - F.lit(1.0)
                )
            ).alias("selic_acumulada_mes_pct"),
            F.count("*").cast("int").alias("quantidade_dias_selic"),
        )
    )

    ipca = (
        spark.table(config.table_name("silver_ipca"))
        .withColumn("mes_referencia", F.trunc("data_referencia", "month"))
        .where(F.col("mes_referencia").between(start, end))
        .groupBy("mes_referencia")
        .agg(
            F.first("valor").alias("ipca_mes_pct"),
            F.count("*").cast("int").alias("quantidade_observacoes_ipca"),
        )
    )

    return selic.join(ipca, on="mes_referencia", how="full")


def validate_monthly_inputs(
    monthly_inputs: DataFrame,
    start_month: str,
    end_month: str,
) -> dict[str, int]:
    """Garante cobertura mensal e uma observação válida de cada fonte."""
    from pyspark.sql import functions as F

    expected = expected_month_count(start_month, end_month)
    metrics = (
        monthly_inputs.agg(
            F.count("*").alias("total_meses"),
            F.countDistinct("mes_referencia").alias("meses_distintos"),
            F.sum(
                F.when(
                    F.col("selic_media_diaria_pct").isNull()
                    | F.col("selic_acumulada_mes_pct").isNull()
                    | F.col("ipca_mes_pct").isNull(),
                    1,
                ).otherwise(0)
            ).alias("meses_incompletos"),
            F.sum(
                F.when(F.col("quantidade_observacoes_ipca") != 1, 1).otherwise(0)
            ).alias("meses_ipca_duplicado"),
            F.sum(
                F.when(F.col("quantidade_dias_selic") <= 0, 1).otherwise(0)
            ).alias("meses_sem_selic"),
        )
        .first()
    )
    result = {
        "total_meses": int(metrics["total_meses"] or 0),
        "meses_distintos": int(metrics["meses_distintos"] or 0),
        "meses_incompletos": int(metrics["meses_incompletos"] or 0),
        "meses_ipca_duplicado": int(metrics["meses_ipca_duplicado"] or 0),
        "meses_sem_selic": int(metrics["meses_sem_selic"] or 0),
        "meses_esperados": expected,
    }
    if (
        result["total_meses"] != expected
        or result["meses_distintos"] != expected
        or result["meses_incompletos"] > 0
        or result["meses_ipca_duplicado"] > 0
        or result["meses_sem_selic"] > 0
    ):
        raise GoldQualityError(
            "gold_inputs: cobertura mensal inválida "
            f"(esperados={expected}, total={result['total_meses']}, "
            f"distintos={result['meses_distintos']}, "
            f"incompletos={result['meses_incompletos']}, "
            f"ipca_duplicado={result['meses_ipca_duplicado']}, "
            f"sem_selic={result['meses_sem_selic']})"
        )
    return result


def build_gold_metrics(monthly_inputs: DataFrame) -> DataFrame:
    """Calcula juros reais e acumulados compostos em 12 meses completos."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    window_12m = (
        Window.orderBy("mes_referencia").rowsBetween(
            Window.currentRow - 11,
            Window.currentRow,
        )
    )
    with_real_rate = monthly_inputs.withColumn(
        "juro_real_mes_pct",
        F.lit(100.0)
        * (
            (
                F.lit(1.0)
                + F.col("selic_acumulada_mes_pct") / F.lit(100.0)
            )
            / (F.lit(1.0) + F.col("ipca_mes_pct") / F.lit(100.0))
            - F.lit(1.0)
        ),
    )
    with_windows = (
        with_real_rate.withColumn(
            "meses_na_janela_12m",
            F.count("*").over(window_12m),
        )
        .withColumn(
            "_selic_acumulada_12m",
            F.lit(100.0)
            * (
                F.exp(
                    F.sum(
                        F.log1p(
                            F.col("selic_acumulada_mes_pct") / F.lit(100.0)
                        )
                    ).over(window_12m)
                )
                - F.lit(1.0)
            ),
        )
        .withColumn(
            "_ipca_acumulado_12m",
            F.lit(100.0)
            * (
                F.exp(
                    F.sum(
                        F.log1p(F.col("ipca_mes_pct") / F.lit(100.0))
                    ).over(window_12m)
                )
                - F.lit(1.0)
            ),
        )
    )

    complete_window = F.col("meses_na_janela_12m") == 12
    return with_windows.select(
        F.col("mes_referencia"),
        F.col("selic_media_diaria_pct")
        .cast(DECIMAL_METRIC_TYPE)
        .alias("selic_media_diaria_pct"),
        F.col("selic_acumulada_mes_pct")
        .cast(DECIMAL_METRIC_TYPE)
        .alias("selic_acumulada_mes_pct"),
        F.col("ipca_mes_pct").cast(DECIMAL_METRIC_TYPE).alias("ipca_mes_pct"),
        F.col("juro_real_mes_pct")
        .cast(DECIMAL_METRIC_TYPE)
        .alias("juro_real_mes_pct"),
        F.when(complete_window, F.col("_selic_acumulada_12m"))
        .cast(DECIMAL_METRIC_TYPE)
        .alias("selic_acumulada_12m_pct"),
        F.when(complete_window, F.col("_ipca_acumulado_12m"))
        .cast(DECIMAL_METRIC_TYPE)
        .alias("ipca_acumulado_12m_pct"),
        F.when(
            complete_window,
            F.lit(100.0)
            * (
                (
                    F.lit(1.0)
                    + F.col("_selic_acumulada_12m") / F.lit(100.0)
                )
                / (
                    F.lit(1.0)
                    + F.col("_ipca_acumulado_12m") / F.lit(100.0)
                )
                - F.lit(1.0)
            ),
        )
        .cast(DECIMAL_METRIC_TYPE)
        .alias("juro_real_acumulado_12m_pct"),
        F.col("quantidade_dias_selic"),
        F.col("meses_na_janela_12m").cast("int"),
        F.current_timestamp().alias("data_atualizacao"),
    )


def build_gold_merge_sql(target_table: str, source_view: str) -> str:
    """Gera MERGE mensal com update apenas quando alguma métrica mudou."""
    metrics = (
        "selic_media_diaria_pct",
        "selic_acumulada_mes_pct",
        "ipca_mes_pct",
        "juro_real_mes_pct",
        "selic_acumulada_12m_pct",
        "ipca_acumulado_12m_pct",
        "juro_real_acumulado_12m_pct",
        "quantidade_dias_selic",
        "meses_na_janela_12m",
    )
    change_condition = " OR ".join(
        f"NOT (target.{column} <=> source.{column})" for column in metrics
    )
    update_assignments = ",\n            ".join(
        f"target.{column} = source.{column}" for column in metrics
    )
    insert_columns = ",\n            ".join(
        ("mes_referencia", *metrics, "data_atualizacao")
    )
    insert_values = ",\n            ".join(
        f"source.{column}"
        for column in ("mes_referencia", *metrics, "data_atualizacao")
    )
    return f"""
        MERGE INTO {target_table} AS target
        USING `{source_view}` AS source
          ON target.mes_referencia = source.mes_referencia
        WHEN MATCHED AND ({change_condition}) THEN
          UPDATE SET
            {update_assignments},
            target.data_atualizacao = source.data_atualizacao
        WHEN NOT MATCHED THEN
          INSERT (
            {insert_columns}
          )
          VALUES (
            {insert_values}
          )
    """


def validate_gold_table(
    spark: SparkSession,
    table_name: str,
    expected_months: int,
) -> dict[str, int]:
    """Valida grão, métricas mensais e disponibilidade da janela de 12 meses."""
    from pyspark.sql import functions as F

    metric_columns = (
        "selic_media_diaria_pct",
        "selic_acumulada_mes_pct",
        "ipca_mes_pct",
        "juro_real_mes_pct",
    )
    null_monthly_condition = F.col(metric_columns[0]).isNull()
    for column in metric_columns[1:]:
        null_monthly_condition = null_monthly_condition | F.col(column).isNull()

    metrics = (
        spark.table(table_name)
        .agg(
            F.count("*").alias("total"),
            F.countDistinct("mes_referencia").alias("meses_distintos"),
            F.sum(F.when(null_monthly_condition, 1).otherwise(0)).alias(
                "metricas_mensais_nulas"
            ),
            F.sum(
                F.when(F.col("selic_acumulada_12m_pct").isNull(), 1).otherwise(0)
            ).alias("acumulados_nulos"),
            F.sum(
                F.when(
                    F.col("selic_acumulada_12m_pct").isNotNull()
                    & (
                        F.col("ipca_acumulado_12m_pct").isNull()
                        | F.col("juro_real_acumulado_12m_pct").isNull()
                    ),
                    1,
                ).otherwise(0)
            ).alias("acumulados_inconsistentes"),
        )
        .first()
    )
    expected_null_windows = min(11, expected_months)
    result = {
        "total": int(metrics["total"] or 0),
        "meses_distintos": int(metrics["meses_distintos"] or 0),
        "metricas_mensais_nulas": int(metrics["metricas_mensais_nulas"] or 0),
        "acumulados_nulos": int(metrics["acumulados_nulos"] or 0),
        "acumulados_inconsistentes": int(
            metrics["acumulados_inconsistentes"] or 0
        ),
    }
    if (
        result["total"] != expected_months
        or result["meses_distintos"] != expected_months
        or result["metricas_mensais_nulas"] > 0
        or result["acumulados_nulos"] != expected_null_windows
        or result["acumulados_inconsistentes"] > 0
    ):
        raise GoldQualityError(
            f"{table_name}: qualidade inválida "
            f"(total={result['total']}, distintos={result['meses_distintos']}, "
            f"mensais_nulas={result['metricas_mensais_nulas']}, "
            f"acumulados_nulos={result['acumulados_nulos']}, "
            f"acumulados_inconsistentes="
            f"{result['acumulados_inconsistentes']})"
        )
    return result


def load_gold(
    spark: SparkSession,
    config: PipelineConfig,
    start_month: str,
    end_month: str,
) -> dict[str, Any]:
    """Calcula, consolida por MERGE e valida a tabela Gold mensal."""
    expected = expected_month_count(start_month, end_month)
    monthly_inputs = build_monthly_inputs(
        spark,
        config,
        start_month,
        end_month,
    )
    validate_monthly_inputs(monthly_inputs, start_month, end_month)
    source = build_gold_metrics(monthly_inputs)

    target_table = config.table_name(GOLD_TABLE)
    source.limit(0).write.format("delta").mode("ignore").saveAsTable(target_table)

    source_view = "gold_monthly_source"
    source.createOrReplaceTempView(source_view)
    try:
        spark.sql(build_gold_merge_sql(target_table, source_view)).collect()
    finally:
        spark.catalog.dropTempView(source_view)

    target_metrics = validate_gold_table(spark, target_table, expected)
    history = spark.sql(f"DESCRIBE HISTORY {target_table} LIMIT 1").first()
    operation_metrics = history["operationMetrics"] or {}
    return {
        "table": target_table,
        "grain": "mes_referencia",
        "start_month": start_month,
        "end_month": end_month,
        "target_rows": target_metrics["total"],
        "distinct_months": target_metrics["meses_distintos"],
        "null_12m_windows": target_metrics["acumulados_nulos"],
        "inserted": int(operation_metrics.get("numTargetRowsInserted", 0)),
        "updated": int(operation_metrics.get("numTargetRowsUpdated", 0)),
    }

"""Tipagem e consolidação idempotente da camada Silver."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .config import PipelineConfig, SeriesConfig, validate_identifier
from .quality import DataQualityError, validate_numeric_range

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


class SilverQualityError(DataQualityError):
    """Violação de qualidade encontrada antes ou depois do MERGE."""


def build_typed_source(
    spark: SparkSession,
    config: PipelineConfig,
    series: SeriesConfig,
) -> DataFrame:
    """Converte os campos brutos sem descartar silenciosamente os inválidos."""
    from pyspark.sql import functions as F

    bronze_table = config.table_name(series.bronze_table)
    return spark.table(bronze_table).select(
        F.expr("try_to_timestamp(data, 'dd/MM/yyyy')")
        .cast("date")
        .alias("data_referencia"),
        F.expr("try_cast(valor AS DECIMAL(18, 6))").alias("valor"),
        F.col("codigo_serie"),
        F.col("nome_serie"),
        F.col("arquivo_origem"),
        F.col("caminho_origem"),
        F.col("data_ingestao").alias("data_ingestao_origem"),
        F.col("dados_resgatados"),
    )


def validate_typed_source(
    typed_source: DataFrame,
    source_name: str,
) -> dict[str, int]:
    """Falha se alguma conversão ou registro resgatado violar o contrato."""
    from pyspark.sql import functions as F

    metrics = (
        typed_source.agg(
            F.count("*").alias("total"),
            F.sum(F.when(F.col("data_referencia").isNull(), 1).otherwise(0)).alias(
                "datas_invalidas"
            ),
            F.sum(F.when(F.col("valor").isNull(), 1).otherwise(0)).alias(
                "valores_invalidos"
            ),
            F.sum(F.when(F.col("dados_resgatados").isNotNull(), 1).otherwise(0)).alias(
                "registros_resgatados"
            ),
        )
        .first()
    )
    result = {
        "total": int(metrics["total"] or 0),
        "datas_invalidas": int(metrics["datas_invalidas"] or 0),
        "valores_invalidos": int(metrics["valores_invalidos"] or 0),
        "registros_resgatados": int(metrics["registros_resgatados"] or 0),
    }

    violations = sum(
        result[key]
        for key in (
            "datas_invalidas",
            "valores_invalidos",
            "registros_resgatados",
        )
    )
    if result["total"] == 0:
        raise SilverQualityError(f"{source_name}: origem Bronze vazia")
    if violations > 0:
        raise SilverQualityError(
            f"{source_name}: conversão inválida "
            f"(datas={result['datas_invalidas']}, "
            f"valores={result['valores_invalidos']}, "
            f"resgatados={result['registros_resgatados']})"
        )
    return result


def deduplicate_source(typed_source: DataFrame) -> DataFrame:
    """Mantém a versão mais recente de cada chave de negócio."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    ordering = Window.partitionBy("data_referencia").orderBy(
        F.col("data_ingestao_origem").desc(),
        F.col("caminho_origem").desc(),
    )
    return (
        typed_source.withColumn("_ordem", F.row_number().over(ordering))
        .where(F.col("_ordem") == 1)
        .drop("_ordem", "dados_resgatados")
        .withColumn("data_atualizacao", F.current_timestamp())
    )


def build_merge_sql(target_table: str, source_view: str) -> str:
    """Gera o MERGE que evita updates quando o valor não mudou."""
    validate_identifier(source_view, "view temporária")
    return f"""
        MERGE INTO {target_table} AS target
        USING `{source_view}` AS source
          ON target.data_referencia = source.data_referencia
        WHEN MATCHED AND NOT (target.valor <=> source.valor) THEN
          UPDATE SET
            target.valor = source.valor,
            target.codigo_serie = source.codigo_serie,
            target.nome_serie = source.nome_serie,
            target.arquivo_origem = source.arquivo_origem,
            target.caminho_origem = source.caminho_origem,
            target.data_ingestao_origem = source.data_ingestao_origem,
            target.data_atualizacao = source.data_atualizacao
        WHEN NOT MATCHED THEN
          INSERT (
            data_referencia,
            valor,
            codigo_serie,
            nome_serie,
            arquivo_origem,
            caminho_origem,
            data_ingestao_origem,
            data_atualizacao
          )
          VALUES (
            source.data_referencia,
            source.valor,
            source.codigo_serie,
            source.nome_serie,
            source.arquivo_origem,
            source.caminho_origem,
            source.data_ingestao_origem,
            source.data_atualizacao
          )
    """


def validate_silver_table(
    spark: SparkSession,
    table_name: str,
) -> dict[str, int]:
    """Garante não nulidade e unicidade da chave de negócio."""
    from pyspark.sql import functions as F

    metrics = (
        spark.table(table_name)
        .agg(
            F.count("*").alias("total"),
            F.countDistinct("data_referencia").alias("chaves_distintas"),
            F.sum(
                F.when(
                    F.col("data_referencia").isNull() | F.col("valor").isNull(),
                    1,
                ).otherwise(0)
            ).alias("nulos"),
        )
        .first()
    )
    result = {
        "total": int(metrics["total"] or 0),
        "chaves_distintas": int(metrics["chaves_distintas"] or 0),
        "nulos": int(metrics["nulos"] or 0),
    }
    if result["nulos"] > 0:
        raise SilverQualityError(
            f"{table_name}: {result['nulos']} chaves ou valores nulos"
        )
    if result["total"] != result["chaves_distintas"]:
        duplicates = result["total"] - result["chaves_distintas"]
        raise SilverQualityError(
            f"{table_name}: {duplicates} chaves de negócio duplicadas"
        )
    return result


def load_silver_series(
    spark: SparkSession,
    config: PipelineConfig,
    series: SeriesConfig,
) -> dict[str, Any]:
    """Tipa, deduplica e consolida uma série com MERGE Delta."""
    typed_source = build_typed_source(spark, config, series)
    source_metrics = validate_typed_source(
        typed_source,
        config.table_name(series.bronze_table),
    )
    range_violations = validate_numeric_range(
        dataframe=typed_source,
        column="valor",
        minimum=series.plausible_min,
        maximum=series.plausible_max,
        rule_name=f"silver_{series.series_id}_faixa_plausivel",
        sample_columns=("data_referencia", "valor", "caminho_origem"),
        error_type=SilverQualityError,
    )
    deduplicated = deduplicate_source(typed_source)
    deduplicated_count = deduplicated.count()

    target_table = config.table_name(series.silver_table)
    (
        deduplicated.limit(0)
        .write.format("delta")
        .mode("ignore")
        .saveAsTable(target_table)
    )

    source_view = f"silver_source_{series.series_id}"
    deduplicated.createOrReplaceTempView(source_view)
    try:
        spark.sql(build_merge_sql(target_table, source_view)).collect()
    finally:
        spark.catalog.dropTempView(source_view)

    target_metrics = validate_silver_table(spark, target_table)
    history = spark.sql(f"DESCRIBE HISTORY {target_table} LIMIT 1").first()
    operation_metrics = history["operationMetrics"] or {}

    return {
        "series_id": series.series_id,
        "table": target_table,
        "business_key": "data_referencia",
        "source_rows": source_metrics["total"],
        "source_duplicates_removed": source_metrics["total"] - deduplicated_count,
        "target_rows": target_metrics["total"],
        "distinct_business_keys": target_metrics["chaves_distintas"],
        "inserted": int(operation_metrics.get("numTargetRowsInserted", 0)),
        "updated": int(operation_metrics.get("numTargetRowsUpdated", 0)),
        "invalid_records": 0,
        "range_violations": range_violations,
    }

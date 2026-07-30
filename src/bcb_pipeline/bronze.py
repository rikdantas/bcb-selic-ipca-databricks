"""Ingestão incremental da camada Bronze com Databricks Auto Loader."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .config import PipelineConfig, SeriesConfig
from .quality import DataQualityError

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


class BronzeQualityError(DataQualityError):
    """Violação de qualidade encontrada após a ingestão Bronze."""


def build_bronze_stream(
    spark: SparkSession,
    config: PipelineConfig,
    series: SeriesConfig,
) -> DataFrame:
    """Monta a leitura incremental mantendo os campos de negócio como string."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType

    raw_schema = StructType(
        [
            StructField("data", StringType(), nullable=True),
            StructField("valor", StringType(), nullable=True),
            StructField("dados_resgatados", StringType(), nullable=True),
        ]
    )

    return (
        spark.readStream.format("cloudFiles")
        .schema(raw_schema)
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.rescuedDataColumn", "dados_resgatados")
        .option("pathGlobFilter", series.filename)
        .option("multiLine", "true")
        .option("mode", "FAILFAST")
        .load(config.landing_path)
        .select(
            F.col("data"),
            F.col("valor"),
            F.lit(series.series_id).cast("int").alias("codigo_serie"),
            F.lit(series.name).alias("nome_serie"),
            F.col("_metadata.file_name").alias("arquivo_origem"),
            F.col("_metadata.file_path").alias("caminho_origem"),
            F.current_timestamp().alias("data_ingestao"),
            F.col("dados_resgatados"),
        )
    )


def validate_bronze_table(
    spark: SparkSession,
    table_name: str,
) -> dict[str, int]:
    """Falha explicitamente se a tabela estiver vazia ou sem campos essenciais."""
    from pyspark.sql import functions as F

    metrics = (
        spark.table(table_name)
        .agg(
            F.count("*").alias("total"),
            F.sum(
                F.when(
                    F.col("data").isNull()
                    | (F.trim(F.col("data")) == "")
                    | F.col("valor").isNull()
                    | (F.trim(F.col("valor")) == ""),
                    1,
                ).otherwise(0)
            ).alias("invalidos"),
        )
        .first()
    )
    result = {
        "total": int(metrics["total"] or 0),
        "invalidos": int(metrics["invalidos"] or 0),
    }

    if result["total"] == 0:
        raise BronzeQualityError(f"{table_name}: tabela Bronze vazia")
    if result["invalidos"] > 0:
        raise BronzeQualityError(
            f"{table_name}: {result['invalidos']} registros sem data ou valor"
        )
    return result


def load_bronze_series(
    spark: SparkSession,
    config: PipelineConfig,
    series: SeriesConfig,
) -> dict[str, Any]:
    """Processa os novos arquivos de uma série e valida a tabela Delta."""
    table_name = config.table_name(series.bronze_table)
    checkpoint_path = config.checkpoint_path(series.bronze_table)
    stream = build_bronze_stream(spark, config, series)

    query = (
        stream.writeStream.option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(table_name)
    )
    query.awaitTermination()

    metrics = validate_bronze_table(spark, table_name)
    progress = query.lastProgress or {}
    return {
        "series_id": series.series_id,
        "table": table_name,
        "checkpoint": checkpoint_path,
        "total_table": metrics["total"],
        "invalid_records": metrics["invalidos"],
        "input_rows_last_batch": int(progress.get("numInputRows") or 0),
    }

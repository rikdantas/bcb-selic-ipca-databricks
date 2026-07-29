# Databricks notebook source
"""Task de tipagem e consolidação idempotente da camada Silver."""

# COMMAND ----------

import json
import sys
from pathlib import Path

project_root = Path.cwd().parent
source_directory = project_root / "src"
if str(source_directory) not in sys.path:
    sys.path.insert(0, str(source_directory))

# COMMAND ----------

from bcb_pipeline.config import PipelineConfig, SERIES_CONFIGS
from bcb_pipeline.silver import load_silver_series

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catálogo")  # noqa: F821
dbutils.widgets.text("schema", "bcb_case", "Schema")  # noqa: F821
dbutils.widgets.text("volume", "landing", "Volume")  # noqa: F821

config = PipelineConfig(
    catalog=dbutils.widgets.get("catalog"),  # noqa: F821
    schema=dbutils.widgets.get("schema"),  # noqa: F821
    volume=dbutils.widgets.get("volume"),  # noqa: F821
)

# COMMAND ----------

results = [
    load_silver_series(spark, config, series)  # noqa: F821
    for series in SERIES_CONFIGS
]

for result in results:
    print(result)

dbutils.notebook.exit(json.dumps(results, ensure_ascii=False))  # noqa: F821

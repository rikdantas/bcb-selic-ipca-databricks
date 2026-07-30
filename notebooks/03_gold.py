# Databricks notebook source
"""Task de consolidação mensal da camada Gold."""

# COMMAND ----------

import json
import sys
from pathlib import Path

project_root = Path.cwd().parent
source_directory = project_root / "src"
if str(source_directory) not in sys.path:
    sys.path.insert(0, str(source_directory))

# COMMAND ----------

from bcb_pipeline.config import PipelineConfig
from bcb_pipeline.gold import load_gold

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catálogo")  # noqa: F821
dbutils.widgets.text("schema", "bcb_case", "Schema")  # noqa: F821
dbutils.widgets.text("volume", "landing", "Volume")  # noqa: F821
dbutils.widgets.text("start_month", "2020-01-01", "Mês inicial")  # noqa: F821
dbutils.widgets.text("end_month", "2024-12-01", "Mês final")  # noqa: F821

config = PipelineConfig(
    catalog=dbutils.widgets.get("catalog"),  # noqa: F821
    schema=dbutils.widgets.get("schema"),  # noqa: F821
    volume=dbutils.widgets.get("volume"),  # noqa: F821
)

# COMMAND ----------

result = load_gold(
    spark,  # noqa: F821
    config,
    dbutils.widgets.get("start_month"),  # noqa: F821
    dbutils.widgets.get("end_month"),  # noqa: F821
)
print(result)
dbutils.notebook.exit(json.dumps(result, ensure_ascii=False))  # noqa: F821

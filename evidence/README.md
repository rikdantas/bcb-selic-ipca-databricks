# Evidências de execução e idempotência

Este documento registra resultados observados no Databricks Free Edition para o
período de janeiro de 2020 a dezembro de 2024. Identificadores de usuário, URL
do workspace e credenciais foram omitidos.

## Consultas de conferência

As contagens podem ser reproduzidas em um notebook SQL ou no SQL Editor:

```sql
SELECT
  'bronze_selic' AS tabela,
  COUNT(*) AS total,
  COUNT(DISTINCT data) AS chaves_distintas
FROM workspace.bcb_case.bronze_selic
UNION ALL
SELECT
  'bronze_ipca',
  COUNT(*),
  COUNT(DISTINCT data)
FROM workspace.bcb_case.bronze_ipca
UNION ALL
SELECT
  'silver_selic',
  COUNT(*),
  COUNT(DISTINCT data_referencia)
FROM workspace.bcb_case.silver_selic
UNION ALL
SELECT
  'silver_ipca',
  COUNT(*),
  COUNT(DISTINCT data_referencia)
FROM workspace.bcb_case.silver_ipca
UNION ALL
SELECT
  'gold_selic_ipca_mensal',
  COUNT(*),
  COUNT(DISTINCT mes_referencia)
FROM workspace.bcb_case.gold_selic_ipca_mensal;
```

O histórico dos `MERGE`s pode ser inspecionado com:

```sql
DESCRIBE HISTORY workspace.bcb_case.silver_selic;
DESCRIBE HISTORY workspace.bcb_case.silver_ipca;
DESCRIBE HISTORY workspace.bcb_case.gold_selic_ipca_mensal;
```

## Carga inicial

As execuções que materializaram inicialmente as camadas produziram:

| Tabela | Inserts iniciais | Total | Chaves distintas |
|---|---:|---:|---:|
| `bronze_selic` | 1.255 linhas ingeridas | 1.255 | 1.255 |
| `bronze_ipca` | 60 linhas ingeridas | 60 | 60 |
| `silver_selic` | 1.255 | 1.255 | 1.255 |
| `silver_ipca` | 60 | 60 | 60 |
| `gold_selic_ipca_mensal` | 60 | 60 | 60 |

Na Gold, exatamente os primeiros 11 meses possuem acumulados de 12 meses
nulos, pois ainda não existe janela completa.

## Reexecuções consecutivas do Workflow

As execuções abaixo usam os mesmos arquivos no Volume, sem novo upload. Uma
execução idempotente deve preservar todas as contagens, sem inserts ou updates.

| Execução | Identificador do run | Resultado |
|---|---:|---|
| A | `1103242205733178` | Sucesso |
| B | `834183333516205` | Sucesso |

| Métrica | Execução A | Execução B |
|---|---:|---:|
| Bronze SELIC — total | 1.255 | 1.255 |
| Bronze SELIC — novas linhas | 0 | 0 |
| Bronze IPCA — total | 60 | 60 |
| Bronze IPCA — novas linhas | 0 | 0 |
| Silver SELIC — total / distintas | 1.255 / 1.255 | 1.255 / 1.255 |
| Silver SELIC — inserts / updates | 0 / 0 | 0 / 0 |
| Silver IPCA — total / distintas | 60 / 60 | 60 / 60 |
| Silver IPCA — inserts / updates | 0 / 0 | 0 / 0 |
| Gold — total / meses distintos | 60 / 60 | 60 / 60 |
| Gold — inserts / updates | 0 / 0 | 0 / 0 |
| Gold — janelas 12m nulas | 11 | 11 |
| Resultado do Workflow | Sucesso | Sucesso |

### Interpretação

- Bronze usa checkpoints independentes do Auto Loader, portanto arquivos já
  processados não geram novas linhas.
- Silver usa `MERGE` pela chave `data_referencia` e atualiza somente quando o
  valor da série mudou.
- Gold usa `MERGE` por `mes_referencia` e atualiza somente quando uma métrica
  calculada mudou.

## Capturas da interface

As imagens foram revisadas para não expor e-mail, URL do workspace, tokens ou
outras credenciais.

### Workflow concluído

A linha do tempo confirma a execução sequencial das tasks Bronze, Silver e
Gold, todas com sucesso:

![Workflow Bronze, Silver e Gold concluído](workflow-success.png)

### Contagens e chaves distintas

A evidência foi gerada em um notebook Python serverless com:

```python
from pyspark.sql import functions as F

tables = [
    ("bronze_selic", "data"),
    ("bronze_ipca", "data"),
    ("silver_selic", "data_referencia"),
    ("silver_ipca", "data_referencia"),
    ("gold_selic_ipca_mensal", "mes_referencia"),
]

results = []

for table_name, business_key in tables:
    metrics = (
        spark.table(f"workspace.bcb_case.{table_name}")
        .agg(
            F.count("*").alias("total"),
            F.countDistinct(business_key).alias("chaves_distintas"),
        )
        .first()
    )
    results.append(
        {
            "tabela": table_name,
            "total": metrics["total"],
            "chaves_distintas": metrics["chaves_distintas"],
        }
    )

display(spark.createDataFrame(results))
```

O resultado comprova igualdade entre o total e as chaves distintas nas cinco
tabelas:

![Contagens e chaves distintas](table-counts.png)

### Histórico do MERGE Silver

Para exibir apenas métricas relevantes e omitir colunas com identificação do
usuário, foi utilizada a consulta:

```python
from pyspark.sql import functions as F

history = (
    spark.sql(
        "DESCRIBE HISTORY workspace.bcb_case.silver_selic"
    )
    .where(F.col("operation") == "MERGE")
    .select(
        "version",
        "timestamp",
        F.col("operationMetrics")["numSourceRows"].alias("linhas_origem"),
        F.col("operationMetrics")["numTargetRowsInserted"].alias("inserts"),
        F.col("operationMetrics")["numTargetRowsUpdated"].alias("updates"),
        F.col("operationMetrics")["numTargetRowsDeleted"].alias("deletes"),
    )
    .orderBy(F.col("version").desc())
    .limit(5)
)

display(history)
```

A versão inicial registra 1.255 inserts. As quatro versões seguintes leem as
mesmas 1.255 linhas de origem, mas registram zero inserts, updates e deletes:

![Histórico do MERGE da Silver SELIC](silver-merge-history.png)

# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 00_setup · catálogo, camadas e volumes
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetro** | `catalogo` (`camara_dev` no target dev, `camara` no prod) |
# MAGIC | **Cria** | `<catalogo>.bronze` · `<catalogo>.silver` · `<catalogo>.gold` e os volumes `bronze.landing` e `bronze.checkpoints` |
# MAGIC | **Regra** | só `IF NOT EXISTS`: rodar de novo não muda nada |
# MAGIC
# MAGIC O catálogo é parâmetro para que **dev e prod nunca escrevam nas mesmas tabelas**: quem decide é o `databricks.yml`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "camara")
CATALOGO = dbutils.widgets.get("catalogo")

for comando in [
    f"CREATE CATALOG IF NOT EXISTS {CATALOGO}",
    f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.bronze COMMENT 'Como veio da API: JSON bruto + metadados de ingestão'",
    f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.silver COMMENT 'Uma linha por despesa / deputado, tipado, limpo e sem duplicata'",
    f"CREATE SCHEMA  IF NOT EXISTS {CATALOGO}.gold   COMMENT 'Respostas à pergunta de negócio'",
    f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.landing",
    f"CREATE VOLUME  IF NOT EXISTS {CATALOGO}.bronze.checkpoints",
]:
    print(comando)
    spark.sql(comando)

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOGO}"))

# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03_gold · esqueleto (próxima etapa)
# MAGIC
# MAGIC **Pergunta de negócio:** onde vai o dinheiro da cota parlamentar? Quais tipos de despesa, partidos e
# MAGIC fornecedores concentram os gastos, e como isso varia mês a mês?
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `<catalogo>.silver.despesas` + `<catalogo>.silver.deputados` |
# MAGIC | **Vai sair** | `<catalogo>.gold.gasto_por_mes_partido_tipo` · `<catalogo>.gold.maiores_fornecedores` |
# MAGIC | **Regra** | `CREATE OR REPLACE`: a Gold é pequena e derivada, recalculada inteira a cada execução |

# COMMAND ----------

dbutils.widgets.text("catalogo", "camara")
CATALOGO = dbutils.widgets.get("catalogo")

print(f"Gold em {CATALOGO}.gold: a implementar depois da Silver")

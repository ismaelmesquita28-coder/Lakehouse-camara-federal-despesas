# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 02_silver · esqueleto (próxima etapa)
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `<catalogo>.bronze.deputados_raw` · `<catalogo>.bronze.despesas_raw` |
# MAGIC | **Vai sair** | `<catalogo>.silver.deputados` (1 linha por deputado) · `<catalogo>.silver.despesas` (1 linha por despesa) |
# MAGIC | **Regra** | `MERGE`: rodar de novo, ou receber a versão corrigida de um mês, nunca duplica |
# MAGIC
# MAGIC Decisões que a Bronze já mostrou que vão ser necessárias:
# MAGIC - **chave da despesa**: `codDocumento` não basta (telefonia vem com `"0"`);
# MAGIC - **versão mais recente**: o mesmo mês pode ter várias extrações na Bronze; vale a de maior `extraido_em`;
# MAGIC - **estornos**: `valorLiquido` negativo;
# MAGIC - **deputado com vários partidos** na mesma legislatura.

# COMMAND ----------

dbutils.widgets.text("catalogo", "camara")
CATALOGO = dbutils.widgets.get("catalogo")

for tabela in ["deputados_raw", "despesas_raw"]:
    nome = f"{CATALOGO}.bronze.{tabela}"
    assert spark.catalog.tableExists(nome), f"{nome} não existe: rode a Bronze antes"
    print(f"{nome}: {spark.table(nome).count()} arquivo(s)")

print("Silver: a implementar na próxima etapa")

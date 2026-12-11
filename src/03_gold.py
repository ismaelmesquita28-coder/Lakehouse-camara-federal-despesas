# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 03_gold: tabelas de resposta
# MAGIC
# MAGIC Pergunta de negócio: onde vai o dinheiro da cota parlamentar (CEAP)?
# MAGIC
# MAGIC | Tabela | Pergunta que responde | Grão |
# MAGIC |---|---|---|
# MAGIC | `gold.gasto_por_tipo_mes` | Em que o dinheiro é gasto, e como isso muda mês a mês? | 1 linha por mês e tipo de despesa |
# MAGIC | `gold.maiores_fornecedores` | Quem recebe o dinheiro? | 1 linha por fornecedor (CNPJ/CPF) no período carregado |
# MAGIC | `gold.gasto_por_uf_mes` | Quais estados gastam mais por deputado? | 1 linha por mês e UF |
# MAGIC | `gold.gasto_por_partido_mes` | Quais partidos gastam mais por deputado? | 1 linha por mês e partido |
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | Entrada | `<catalogo>.silver.despesas`, `<catalogo>.silver.deputados` e `<catalogo>.silver.filiacao_partidaria` |
# MAGIC | Medida | `valor_liquido`: valor debitado da cota, com estornos negativos |
# MAGIC | Regra | `CREATE OR REPLACE`: tabelas pequenas e derivadas, recalculadas a cada execução. `COMMENT` na tabela e em todas as colunas. Soma de cada tabela conferida contra a Silver |


# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "camara")
CATALOGO  = dbutils.widgets.get("catalogo").strip()
DESPESAS  = f"{CATALOGO}.silver.despesas"
DEPUTADOS = f"{CATALOGO}.silver.deputados"
FILIACAO  = f"{CATALOGO}.silver.filiacao_partidaria"
GOLD      = f"{CATALOGO}.gold"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")


def criar_gold(tabela, comentario, colunas, consulta):
    """CREATE OR REPLACE com COMMENT na tabela e em cada coluna. Falha se alguma coluna ficar sem comentário."""
    nome = f"{GOLD}.{tabela}"
    spark.sql(f"CREATE OR REPLACE TABLE {nome} COMMENT '{comentario}' AS {consulta}")
    sem_comentario = set(spark.table(nome).columns) - set(colunas)
    assert not sem_comentario, f"{nome}: colunas sem COMMENT: {sem_comentario}"
    for coluna, texto in colunas.items():
        spark.sql(f"ALTER TABLE {nome} ALTER COLUMN {coluna} COMMENT '{texto}'")
    print(f"{nome}: {spark.table(nome).count()} linhas")
    return nome

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Gasto por tipo de despesa e mês
# MAGIC Inclui todos os lançamentos, inclusive os com alerta de qualidade. Estornos entram com valor negativo, porque
# MAGIC devolvem o valor à cota; a coluna `estornos` mostra o total.

# COMMAND ----------

T_TIPO = criar_gold(
    "gasto_por_tipo_mes",
    "Gasto da cota parlamentar por mês e tipo de despesa. Pergunta: em que o dinheiro é gasto, e como muda mês a mês?",
    {
        "ano":            "Ano de competência",
        "mes":            "Mês de competência, 1 a 12",
        "tipo_despesa":   "Categoria da cota, como a Câmara publica",
        "valor_liquido":  "Soma do valor que pesou na cota, em R$, já descontados os estornos",
        "estornos":       "Parte negativa do valor_liquido: bilhetes cancelados, em R$",
        "lancamentos":    "Quantidade de lançamentos",
        "deputados":      "Deputados distintos com pelo menos um lançamento do tipo no mês",
        "pct_do_mes":     "Participação do tipo no gasto total do mês, em %",
        "posicao_no_mes": "Posição do tipo no mês, do maior gasto (1) para o menor",
    },
    f"""
    SELECT ano, mes, tipo_despesa,
           sum(valor_liquido)                                          AS valor_liquido,
           sum(CASE WHEN estorno THEN valor_liquido ELSE 0 END)        AS estornos,
           count(*)                                                    AS lancamentos,
           count(DISTINCT id_deputado)                                 AS deputados,
           round(100 * sum(valor_liquido)
                 / sum(sum(valor_liquido)) OVER (PARTITION BY ano, mes), 2) AS pct_do_mes,
           rank() OVER (PARTITION BY ano, mes ORDER BY sum(valor_liquido) DESC) AS posicao_no_mes
    FROM {DESPESAS}
    GROUP BY ano, mes, tipo_despesa
    """,
)
display(spark.table(T_TIPO).where("posicao_no_mes <= 5").orderBy("ano", "mes", "posicao_no_mes"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gasto por fornecedor
# MAGIC
# MAGIC | Decisão | Motivo |
# MAGIC |---|---|
# MAGIC | Exclui linhas com o alerta `cnpj_cpf_invalido` | são 4 CNPJs fictícios usados pela Câmara quando não há CNPJ: 3 de telefonia interna (`00000000000001` `CELULAR FUNCIONAL`, `...02` `LINHA DIRETA`, `...06` `RAMAL`) e o `00000000000010`, que agrupa fornecedores estrangeiros de software (Adobe, Zoom, ChatGPT, Google), cerca de R$ 549 mil no ano. Sem CNPJ não é possível identificar o fornecedor; os nomes vêm escritos de várias formas. Esse gasto aparece em `gasto_por_tipo_mes` e `gasto_por_uf_mes` e é somado de volta na conferência |
# MAGIC | Um nome por CNPJ | 133 CNPJs aparecem com mais de um nome (`Cia Aérea - TAM`, `TAM`). Usa o nome mais frequente |
# MAGIC | Todos os fornecedores | a tabela traz todos; `posicao` permite filtrar o topo. Assim a soma pode ser conferida contra a Silver |

# COMMAND ----------

T_FORN = criar_gold(
    "maiores_fornecedores",
    "Gasto da cota parlamentar por fornecedor (CNPJ/CPF) no período carregado, sem os CNPJs fictícios (telefonia interna e fornecedores estrangeiros sem CNPJ). Pergunta: quem recebe o dinheiro?",
    {
        "posicao":             "Posição do fornecedor, do que mais recebeu (1) para o que menos recebeu",
        "cnpj_cpf_fornecedor": "CNPJ ou CPF do fornecedor, só dígitos",
        "tipo_fornecedor":     "CNPJ ou CPF",
        "fornecedor":          "Nome mais frequente do fornecedor nos lançamentos",
        "tipo_despesa_principal": "Tipo de despesa em que o fornecedor mais recebeu",
        "valor_liquido":       "Soma do valor que pesou na cota, em R$, já descontados os estornos",
        "pct_do_total":        "Participação no gasto total com fornecedores do período, em %",
        "lancamentos":         "Quantidade de lançamentos",
        "deputados":           "Deputados distintos que usaram a cota com o fornecedor",
        "primeiro_mes":        "Primeiro mês de competência com lançamento do fornecedor (primeiro dia do mês)",
        "ultimo_mes":          "Último mês de competência com lançamento do fornecedor (primeiro dia do mês)",
    },
    f"""
    WITH base AS (
      SELECT * FROM {DESPESAS} WHERE NOT array_contains(dq_alertas, 'cnpj_cpf_invalido')
    ),
    por_tipo AS (
      SELECT cnpj_cpf_fornecedor, tipo_despesa, sum(valor_liquido) AS valor
      FROM base GROUP BY ALL
    ),
    principal AS (
      SELECT cnpj_cpf_fornecedor, max_by(tipo_despesa, struct(valor, tipo_despesa)) AS tipo_despesa_principal   -- empate: maior nome
      FROM por_tipo GROUP BY cnpj_cpf_fornecedor
    ),
    agregado AS (
      SELECT cnpj_cpf_fornecedor,
             max(tipo_fornecedor)                AS tipo_fornecedor,
             mode(fornecedor, true)              AS fornecedor,      -- true: empate resolvido sempre igual
             sum(valor_liquido)                  AS valor_liquido,
             count(*)                            AS lancamentos,
             count(DISTINCT id_deputado)         AS deputados,
             min(make_date(ano, mes, 1))         AS primeiro_mes,
             max(make_date(ano, mes, 1))         AS ultimo_mes
      FROM base GROUP BY cnpj_cpf_fornecedor
    )
    SELECT rank() OVER (ORDER BY a.valor_liquido DESC)                       AS posicao,
           a.cnpj_cpf_fornecedor, a.tipo_fornecedor, a.fornecedor, p.tipo_despesa_principal,
           a.valor_liquido,
           round(100 * a.valor_liquido / sum(a.valor_liquido) OVER (), 3)    AS pct_do_total,
           a.lancamentos, a.deputados, a.primeiro_mes, a.ultimo_mes
    FROM agregado a JOIN principal p USING (cnpj_cpf_fornecedor)
    """,
)
display(spark.table(T_FORN).where("posicao <= 20").orderBy("posicao"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gasto por UF e mês
# MAGIC `silver.deputados` tem uma linha por deputado e partido, e um `JOIN` direto repetiria o gasto de quem trocou de
# MAGIC partido. Por isso a UF é obtida antes, uma por deputado (nenhum deputado tem duas UFs). A comparação usa o valor por
# MAGIC deputado, porque o tamanho das bancadas varia (SP tem 70 deputados, RR tem 8).

# COMMAND ----------

T_UF = criar_gold(
    "gasto_por_uf_mes",
    "Gasto da cota parlamentar por mês e UF do deputado. Pergunta: quais estados gastam mais por deputado?",
    {
        "ano":                 "Ano de competência",
        "mes":                 "Mês de competência, 1 a 12",
        "sigla_uf":            "UF pela qual o deputado foi eleito",
        "valor_liquido":       "Soma do valor que pesou na cota, em R$, já descontados os estornos",
        "deputados_com_gasto": "Deputados da UF com pelo menos um lançamento no mês",
        "valor_por_deputado":  "valor_liquido dividido por deputados_com_gasto, em R$",
        "lancamentos":         "Quantidade de lançamentos",
        "posicao_no_mes":      "Posição da UF no mês pelo valor_por_deputado, do maior (1) para o menor",
    },
    f"""
    WITH uf AS (
      SELECT id_deputado, max(sigla_uf) AS sigla_uf FROM {DEPUTADOS} GROUP BY id_deputado
    ),
    agregado AS (
      SELECT d.ano, d.mes, u.sigla_uf,
             sum(d.valor_liquido)          AS valor_liquido,
             count(DISTINCT d.id_deputado) AS deputados_com_gasto,
             count(*)                      AS lancamentos
      FROM {DESPESAS} d JOIN uf u USING (id_deputado)
      GROUP BY d.ano, d.mes, u.sigla_uf
    )
    SELECT ano, mes, sigla_uf, valor_liquido, deputados_com_gasto,
           cast(valor_liquido / deputados_com_gasto AS DECIMAL(14,2))               AS valor_por_deputado,
           lancamentos,
           rank() OVER (PARTITION BY ano, mes ORDER BY valor_liquido / deputados_com_gasto DESC) AS posicao_no_mes
    FROM agregado
    """,
)
display(spark.table(T_UF).orderBy("ano", "mes", "posicao_no_mes"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gasto por partido e mês
# MAGIC Deputados que trocaram de partido na legislatura somam cerca de 31% do gasto, então o partido de cada despesa é o
# MAGIC da data dela, tirado de `silver.filiacao_partidaria`:
# MAGIC
# MAGIC | Decisão | Motivo |
# MAGIC |---|---|
# MAGIC | Data de referência = `data_documento`; sem data (telefonia), o último dia do mês de competência | é a data em que o gasto aconteceu |
# MAGIC | Partido = o do período que contém a data de referência | um deputado que trocou de partido no meio do mês tem o gasto dividido pela data de cada documento |
# MAGIC | Data anterior ao primeiro período do deputado: partido do primeiro período | documentos emitidos antes da posse (até 349 dias antes da competência); a contagem aparece abaixo |
# MAGIC | Valor por deputado | o tamanho das bancadas varia muito, como nas UFs |

# COMMAND ----------

com_partido = spark.sql(f"""
    WITH despesas AS (
      SELECT *, coalesce(data_documento, last_day(make_date(ano, mes, 1))) AS data_ref FROM {DESPESAS}
    ),
    primeiro AS (
      SELECT id_deputado, min_by(sigla_partido, inicio) AS partido_inicial FROM {FILIACAO} GROUP BY id_deputado
    )
    SELECT d.*, coalesce(f.sigla_partido, p.partido_inicial) AS sigla_partido, f.sigla_partido IS NULL AS antes_do_primeiro_periodo
    FROM despesas d
    LEFT JOIN {FILIACAO} f
      ON f.id_deputado = d.id_deputado
     AND cast(d.data_ref AS TIMESTAMP) >= f.inicio
     AND (f.fim IS NULL OR cast(d.data_ref AS TIMESTAMP) < f.fim)
    LEFT JOIN primeiro p ON p.id_deputado = d.id_deputado
""")
com_partido.createOrReplaceTempView("despesas_com_partido")

atribuicao = spark.sql("""
    SELECT count(*) AS lancamentos,
           count_if(antes_do_primeiro_periodo) AS antes_do_primeiro_periodo,
           count_if(sigla_partido IS NULL)     AS sem_partido
    FROM despesas_com_partido
""")
display(atribuicao)
assert atribuicao.first().sem_partido == 0, "despesa sem partido: deputado sem período em silver.filiacao_partidaria"

# COMMAND ----------

T_PARTIDO = criar_gold(
    "gasto_por_partido_mes",
    "Gasto da cota parlamentar por mês e partido do deputado na data de cada despesa. Pergunta: quais partidos gastam mais por deputado?",
    {
        "ano":                 "Ano de competência",
        "mes":                 "Mês de competência, 1 a 12",
        "sigla_partido":       "Partido do deputado na data da despesa",
        "valor_liquido":       "Soma do valor que pesou na cota, em R$, já descontados os estornos",
        "deputados_com_gasto": "Deputados do partido com pelo menos um lançamento no mês",
        "valor_por_deputado":  "valor_liquido dividido por deputados_com_gasto, em R$",
        "lancamentos":         "Quantidade de lançamentos",
        "pct_do_mes":          "Participação do partido no gasto total do mês, em %",
        "posicao_no_mes":      "Posição do partido no mês pelo valor_por_deputado, do maior (1) para o menor",
    },
    """
    WITH agregado AS (
      SELECT ano, mes, sigla_partido,
             sum(valor_liquido)          AS valor_liquido,
             count(DISTINCT id_deputado) AS deputados_com_gasto,
             count(*)                    AS lancamentos
      FROM despesas_com_partido
      GROUP BY ano, mes, sigla_partido
    )
    SELECT ano, mes, sigla_partido, valor_liquido, deputados_com_gasto,
           cast(valor_liquido / deputados_com_gasto AS DECIMAL(14,2))                         AS valor_por_deputado,
           lancamentos,
           round(100 * valor_liquido / sum(valor_liquido) OVER (PARTITION BY ano, mes), 2)  AS pct_do_mes,
           rank() OVER (PARTITION BY ano, mes ORDER BY valor_liquido / deputados_com_gasto DESC) AS posicao_no_mes
    FROM agregado
    """,
)
display(spark.table(T_PARTIDO).orderBy("ano", "mes", "posicao_no_mes"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Conferência contra a Silver
# MAGIC Cada tabela deve somar o mesmo `valor_liquido` e o mesmo número de lançamentos que a Silver. Na tabela de
# MAGIC fornecedores, o valor excluído (CNPJs fictícios) é somado de volta. Como os valores são `DECIMAL`, a diferença
# MAGIC esperada é zero.

# COMMAND ----------

conferencia = spark.sql(f"""
    WITH silver AS (
      SELECT sum(valor_liquido) AS valor, count(*) AS lancamentos,
             sum(CASE WHEN array_contains(dq_alertas, 'cnpj_cpf_invalido') THEN valor_liquido ELSE 0 END) AS valor_fora,
             count_if(array_contains(dq_alertas, 'cnpj_cpf_invalido'))                                      AS lancamentos_fora
      FROM {DESPESAS}
    ),
    gold AS (
      SELECT 'gasto_por_tipo_mes'   AS tabela, sum(valor_liquido) AS valor, sum(lancamentos) AS lancamentos, false AS sem_cnpj_ficticio FROM {T_TIPO}
      UNION ALL
      SELECT 'maiores_fornecedores',           sum(valor_liquido),          sum(lancamentos),                true                  FROM {T_FORN}
      UNION ALL
      SELECT 'gasto_por_uf_mes',               sum(valor_liquido),          sum(lancamentos),                false                 FROM {T_UF}
      UNION ALL
      SELECT 'gasto_por_partido_mes',          sum(valor_liquido),          sum(lancamentos),                false                 FROM {T_PARTIDO}
    )
    SELECT g.tabela,
           g.valor                                                          AS soma_na_gold,
           CASE WHEN g.sem_cnpj_ficticio THEN s.valor_fora ELSE 0 END           AS fora_por_decisao,
           s.valor                                                          AS soma_na_silver,
           g.valor + CASE WHEN g.sem_cnpj_ficticio THEN s.valor_fora ELSE 0 END - s.valor AS diferenca,
           g.lancamentos + CASE WHEN g.sem_cnpj_ficticio THEN s.lancamentos_fora ELSE 0 END = s.lancamentos
             AND g.valor + CASE WHEN g.sem_cnpj_ficticio THEN s.valor_fora ELSE 0 END = s.valor AS bate
    FROM gold g CROSS JOIN silver s
""")
display(conferencia)
assert conferencia.filter("NOT bate").count() == 0, "a soma de alguma tabela Gold não bate com a Silver"

# COMMAND ----------

# MAGIC %md
# MAGIC Conferência por mês.

# COMMAND ----------

por_mes = spark.sql(f"""
    SELECT s.ano, s.mes, s.valor AS silver, t.valor AS gold_tipo, u.valor AS gold_uf, p.valor AS gold_partido,
           s.valor = t.valor AND s.valor = u.valor AND s.valor = p.valor AS bate
    FROM (SELECT ano, mes, sum(valor_liquido) AS valor FROM {DESPESAS} GROUP BY ALL) s
    JOIN (SELECT ano, mes, sum(valor_liquido) AS valor FROM {T_TIPO}  GROUP BY ALL) t USING (ano, mes)
    JOIN (SELECT ano, mes, sum(valor_liquido) AS valor FROM {T_UF}    GROUP BY ALL) u USING (ano, mes)
    JOIN (SELECT ano, mes, sum(valor_liquido) AS valor FROM {T_PARTIDO} GROUP BY ALL) p USING (ano, mes)
    ORDER BY s.ano, s.mes
""")
display(por_mes)
assert por_mes.filter("NOT bate").count() == 0, "algum mês da Gold não bate com a Silver"

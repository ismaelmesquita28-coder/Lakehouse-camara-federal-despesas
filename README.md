# Lakehouse-camara-federal-despesas

Pipeline medalhão no Databricks Free Edition com a API de Dados Abertos da Câmara dos Deputados.

**Pergunta de negócio:** onde vai o dinheiro da cota parlamentar (CEAP)? Quais tipos de despesa, partidos e
fornecedores concentram os gastos, e como isso varia mês a mês?

**API:** `https://dadosabertos.camara.leg.br/api/v2`, sem autenticação. Endpoints `/deputados?idLegislatura=57`
e `/deputados/{id}/despesas?ano=&mes=` (uma chamada por deputado e por mês).

## Estrutura

```
setup ─┬─ bronze_deputados ── silver_deputados ─┬─ gold
       └─ bronze_despesas ─────────────────────┴─ silver_despesas ─┘
```

| Camada | Notebook | Sai | O que garante |
|---|---|---|---|
| setup | `src/00_setup.py` | catálogo, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints` | só `IF NOT EXISTS` |
| Bronze | `src/01_bronze.py` (um notebook, widget `topico`) | `landing/<topico>/...json`, `bronze.deputados_raw`, `bronze.despesas_raw` | cada arquivo conferido contra o `X-Total-Count` da API; mês gravado inteiro ou não gravado; Auto Loader com um checkpoint por tópico |
| Silver | `src/02_silver_deputados.py`, `src/02_silver_despesas.py` | `silver.deputados`, `silver.despesas` | contrato explícito com `COMMENT`, escopo com contagens, 8 regras de qualidade, `MERGE` por chave com versão (o 2º `MERGE` mexe em 0 linhas) |
| Gold | `src/03_gold.py` | `gold.gasto_por_tipo_mes`, `gold.maiores_fornecedores`, `gold.gasto_por_uf_mes` | `CREATE OR REPLACE`, `COMMENT` em toda coluna, soma conferida contra a Silver |

## Decisões que o dado obrigou

| Achado | Decisão |
|---|---|
| Com exatamente 100 itens, a API aponta para uma página 2 vazia com `X-Total-Count: 0` | o total vale o da **primeira** página; a conferência da landing pegou esse bug |
| A API não tem id de lançamento: `codDocumento` vem `0` na telefonia e se repete na emissão e no estorno de passagem | chave composta (deputado, mês, tipo, fornecedor, documento, parcela, data, valor) + `seq` para 9 empates |
| `valorLiquido` vem **negativo** em despesas reembolsadas em lote (`cod_lote` preenchido) | `valor_liquido` com o sinal do documento; o original fica em `valor_liquido_api`. Sem isso, jan/2025 somaria −12,9 milhões |
| Auxílio-moradia vem sem glosa | `valor_glosa` aceita nulo: zero seria inventar o dado |
| 4 "CNPJs" como `00000000000006` (2.908 linhas) são telefonia interna da Câmara | regra de qualidade marca (`dq_alertas`); a Gold tira do ranking de fornecedores |
| 242 meses de deputado passam da cota mensal | **não** é regra: o saldo da cota acumula ao longo do ano |
| Quem trocou de partido aparece uma vez por partido, sem data | `silver.deputados` tem uma linha por deputado e partido |
| Os deputados que trocaram de partido somam 31% do gasto, e a API não diz quando trocaram | a Gold **não** tem gasto por partido: seria chute. Próximo passo: tópico `/deputados/{id}/historico`, que tem as datas |

## Rodar

O projeto é um Databricks Asset Bundle. O target `dev` grava no catálogo `camara_dev`, o `prod` em `camara`.
Parâmetros do Job: `catalogo`, `legislatura` (57), `ano` (2025), `meses` (`1,2,3` ou `todos`).

```powershell
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run -t dev lakehouse_camara_federal_despesas
databricks bundle run -t dev lakehouse_camara_federal_despesas --params meses=todos
```

Cada execução **reextrai** os meses pedidos e a lista de deputados: a landing guarda todas as versões, e a Silver
usa a mais nova de cada mês. Um mês leva cerca de 2 minutos (uma chamada por deputado); o ano inteiro, cerca de 25.
As tarefas de Bronze tentam de novo até 2 vezes se a API falhar.

## Job (`resources/lakehouse_camara_federal_despesas.job.yml`)

| Onde | Parâmetro | Para quê |
|---|---|---|
| Job | `catalogo`, `legislatura`, `ano`, `meses` | valem para todas as tasks; vêm das variáveis do bundle (dev usa `camara_dev`, prod usa `camara` e `meses=todos`) |
| Task `bronze_*` | `topico` (`deputados` / `despesas`), `extrair` | o mesmo notebook `01_bronze.py` vira duas tasks; o tópico decide endpoint, pasta e tabela |

`depends_on`: `setup` → `bronze_deputados` e `bronze_despesas` (em paralelo) → `silver_deputados` → `silver_despesas`
(que espera também `bronze_despesas`) → `gold`. As tasks de Bronze tentam de novo até 2 vezes; o Job tem limite de 2 h.

**Execução completa de referência** (dev, parâmetros padrão `camara_dev` / 57 / 2025 / `1,2,3`):
[run 600799801780320](https://dbc-b8936182-5138.cloud.databricks.com/jobs/239664008104320/runs/600799801780320):
6 de 6 tasks com sucesso na 1ª tentativa, em 6 min 19 s. A Gold soma R$ 61.132.345,15, igual à Silver.

## Repositório e Git folder

- GitHub: https://github.com/ismaelmesquita28-coder/Lakehouse-camara-federal-despesas
- Git folder no Databricks: `/Workspace/Users/<seu usuário>/Lakehouse-camara-federal-despesas`, ligado a este
  repositório pela conta do GitHub vinculada ao workspace (Settings → Linked accounts).

O histórico tem um commit por etapa do projeto (estrutura, landing, Bronze, Silver, qualidade, Gold), feitos ao
longo do trabalho. Para trazer para o workspace o que foi enviado ao GitHub, use **Pull** no Git folder; para
publicar o Job a partir dele, rode `databricks bundle deploy` na pasta do Git folder ou na cópia local.

# Lakehouse-camara-federal-despesas

Pipeline medalhão no Databricks Free Edition com a API de Dados Abertos da Câmara dos Deputados.

**Pergunta de negócio:** onde vai o dinheiro da cota parlamentar (CEAP)? Quais tipos de despesa, partidos e
fornecedores concentram os gastos, e como isso varia mês a mês?

## Estrutura

| Camada | Notebook | Tabelas |
|---|---|---|
| setup | `src/00_setup.py` | catálogo, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints` |
| Bronze | `src/01_bronze.py` (um notebook, parâmetro `topico`) | `bronze.deputados_raw`, `bronze.despesas_raw` |
| Silver | `src/02_silver_deputados.py`, `src/02_silver_despesas.py` | `silver.deputados`, `silver.despesas`: contrato explícito, MERGE por chave com versão |
| Gold | `src/03_gold.py` | agregados para a pergunta *(próxima etapa)* |

API: `https://dadosabertos.camara.leg.br/api/v2` (`/deputados` e `/deputados/{id}/despesas`), sem autenticação.

## Rodar

O projeto é um Databricks Asset Bundle. O target `dev` grava no catálogo `camara_dev` e o `prod` em `camara`.

```powershell
databricks bundle deploy -t dev
databricks bundle run -t dev lakehouse_camara_federal_despesas
databricks bundle run -t dev lakehouse_camara_federal_despesas --params meses=todos
```

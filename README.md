# Lakehouse-camara-federal-despesas

Pipeline medalhão no Databricks Free Edition com a API de Dados Abertos da Câmara dos Deputados: da API até
a Gold, com conferência em cada camada, `MERGE` idempotente e um Job descrito em `databricks.yml`.

## A pergunta

**Onde vai o dinheiro da cota parlamentar (CEAP)?**

Cada deputado tem uma cota mensal para despesas do mandato (passagens, divulgação, aluguel de carro, escritório...).
A Câmara publica cada lançamento. A pergunta se abre em três, e cada uma é uma tabela Gold:

| Pergunta | Tabela Gold | Resposta em 2025 (ano inteiro, prod) |
|---|---|---|
| **Em que** se gasta, mês a mês? | `gold.gasto_por_tipo_mes` | Divulgação da atividade parlamentar leva **38,6%** do total. Depois: passagens SIGEPA (18,3%), locação de veículos (15,8%), escritório (12,6%) |
| **Quem recebe?** | `gold.maiores_fornecedores` | TAM (11,8%), GOL (4,2%), AZUL (2,8%), Facebook (1,2%) e uma locadora de veículos (1,2%), entre 22.218 fornecedores |
| **De onde** vem o gasto (por deputado)? | `gold.gasto_por_uf_mes` | RR, AC e RO gastam mais por deputado (cerca de R$ 600 mil no ano); SP, GO e DF, menos (R$ 430 mil a 470 mil) |

Total de 2025: **R$ 264.147.764,15** em **235.725** lançamentos.

**A que a Gold não responde: gasto por partido.** Ver [decisões](#decisões-que-o-dado-obrigou).

## A API

`https://dadosabertos.camara.leg.br/api/v2`: pública, sem autenticação, JSON, paginada.

| Endpoint | O que traz | Como é chamado |
|---|---|---|
| `/deputados?idLegislatura=57` | lista de deputados da legislatura (2023–2027) | uma vez por execução |
| `/deputados/{id}/despesas?ano=&mes=` | lançamentos da cota de um deputado num mês | uma chamada (paginada) **por deputado e por mês**: 649 por mês (todos os deputados da legislatura), 6 em paralelo |

**Por que esta API:** é dado público de interesse real, sem chave de acesso, e tem os problemas de um dado de
verdade: não tem id de lançamento, o sinal do valor muda conforme o tipo de reembolso, o formato de um campo
mudou no meio do ano e há CNPJs fictícios. Cada um virou uma decisão escrita.

**Como a extração trata a API:** paginação de 100 itens seguindo o link `next`; até 6 tentativas com espera
crescente (1, 2, 4... segundos) em erro 429, 5xx ou de rede; o total de cada chamada (`X-Total-Count`) é guardado junto com o dado para
a conferência.

## Desenho das camadas

```
API da Câmara
   │  01_bronze.py (extrai)        um arquivo JSON por extração, nunca sobrescrito
   ▼
landing  /Volumes/<catalogo>/bronze/landing/
           deputados/legislatura=57/20251211T120000Z.json
           despesas/ano=2025/mes=03/20251211T120000Z.json
   │  01_bronze.py (Auto Loader, availableNow, um checkpoint por tópico)
   ▼
Bronze   bronze.deputados_raw · bronze.despesas_raw          o JSON como veio + total da API
   │  02_silver_*.py (MERGE por chave com versão)
   ▼
Silver   silver.deputados · silver.despesas                  tipado, com contrato e qualidade
   │  03_gold.py (CREATE OR REPLACE)
   ▼
Gold     gold.gasto_por_tipo_mes · gold.maiores_fornecedores · gold.gasto_por_uf_mes
```

| Camada | Notebook | Garante |
|---|---|---|
| setup | `src/00_setup.py` | catálogo, schemas `bronze`/`silver`/`gold`, volumes `landing` e `checkpoints`; só `IF NOT EXISTS` |
| Landing + Bronze | `src/01_bronze.py`: **um** notebook; o widget `topico` decide endpoint, pasta e tabela | mês gravado inteiro ou não gravado; cada arquivo relido e conferido contra o `X-Total-Count` da API; Bronze conferida contra a landing |
| Silver | `src/02_silver_deputados.py`, `src/02_silver_despesas.py` | `CREATE TABLE` com schema explícito e `COMMENT` em toda coluna; escopo escrito com contagens; 8 regras de qualidade; `MERGE` executado duas vezes, e o 2º mexe em 0 linhas; Silver conferida contra a Bronze |
| Gold | `src/03_gold.py` | `CREATE OR REPLACE`; `COMMENT` na tabela e em toda coluna; soma e número de lançamentos conferidos contra a Silver, no total e mês a mês, com diferença zero |

## Grão, chave, versão e escopo

| Tabela | Grão (1 linha =) | Chave | Versão | Escopo |
|---|---|---|---|---|
| `bronze.deputados_raw` | 1 extração da lista de uma legislatura | `_source_file` | `extraido_em` (carimbo UTC no nome do arquivo) | toda extração fica, inclusive as repetidas: a Bronze é o histórico |
| `bronze.despesas_raw` | 1 extração de 1 mês, com o array de deputados e o de despesas | `_source_file` | `extraido_em` | idem; o Auto Loader só lê arquivo novo |
| `silver.deputados` | 1 deputado **em 1 partido**, numa legislatura | `(legislatura, id_deputado, sigla_partido)` | `_extraido_em`; atualiza só se a foto é mais nova **e** `_hash_atributos` mudou | só a extração mais nova de cada legislatura; 22 linhas idênticas da API (879 → 857) removidas; 649 deputados, 185 com mais de um partido |
| `silver.despesas` | 1 lançamento da cota | `id_despesa` = SHA-256 de `(id_deputado, ano, mes, tipo_despesa, cnpj_cpf_fornecedor, cod_documento, num_documento, parcela, data_documento, valor_documento)` + `seq` | `_extraido_em` + `_hash_atributos`, como acima; lançamento que sumiu da foto mais nova é apagado (`WHEN NOT MATCHED BY SOURCE`) | só a foto mais nova de cada `(ano, mes)`. **Nada é filtrado**: estornos, telefonia sem documento, glosa nula e alertas de qualidade ficam, marcados (`estorno`, `dq_alertas`) |
| `gold.gasto_por_tipo_mes` | 1 mês × 1 tipo de despesa | `(ano, mes, tipo_despesa)` | recalculada a cada execução | todos os lançamentos da Silver |
| `gold.maiores_fornecedores` | 1 fornecedor (CNPJ/CPF) no período | `cnpj_cpf_fornecedor` | recalculada | sem os 4 CNPJs fictícios (ver abaixo); a conferência soma esse valor de volta |
| `gold.gasto_por_uf_mes` | 1 mês × 1 UF | `(ano, mes, sigla_uf)` | recalculada | todos os lançamentos; UF tirada uma vez por deputado, para não repetir o gasto de quem trocou de partido |

**Por que a chave da despesa é composta:** a API não tem id de lançamento. `codDocumento` vem `0` na telefonia e
se repete na emissão e no estorno de uma passagem. Com os 10 campos acima ainda sobram empates exatos (94 no ano),
separados pelo `seq`, numerado em ordem de `hash_atributos` para que a mesma foto gere sempre o mesmo id.

**Por que "versão" é data + hash:** a Câmara republica meses passados. Reextrair um mês que não mudou não pode
reescrever nada (o `MERGE` mexe em 0 linhas); um lançamento corrigido pela Câmara é atualizado; um excluído é apagado.

**Qualidade (`silver.despesas`):** 4 regras **falham o Job** (chave nula ou repetida, deputado sem cadastro,
líquido maior que o documento, data no futuro), todas com 0 linhas. Outras 4 **marcam** a linha em `dq_alertas`
(valor fora da faixa, data longe da competência, CNPJ/CPF inválido, líquido ≠ documento − glosa). Cada regra mostra
quantas linhas viola e por que tem essa decisão: ver a seção 4.1 do notebook.

## Decisões que o dado obrigou

| Achado | Decisão |
|---|---|
| Com exatamente 100 itens, a API aponta para uma página 2 vazia com `X-Total-Count: 0` | o total vale o da **primeira** página; a conferência da landing pegou esse bug |
| A API não tem id de lançamento: `codDocumento` vem `0` na telefonia e se repete na emissão e no estorno de passagem | chave composta + `seq` (acima) |
| `valorLiquido` vem **negativo** em despesas reembolsadas em lote (`cod_lote` preenchido) | `valor_liquido` com o sinal do documento; o original fica em `valor_liquido_api`. Sem isso, jan/2025 somaria −12,9 milhões |
| A partir de ago/2025 as passagens SIGEPA vêm com `codDocumento` em **GUID**, não número | `cod_documento` é `STRING`. Achado na 1ª execução do ano inteiro (prod), que falhou no cast; a Silver foi reconstruída a partir da Bronze |
| Auxílio-moradia vem sem glosa | `valor_glosa` aceita nulo: zero seria inventar o dado |
| 4 "CNPJs" fictícios (`00000000000001`/`02`/`06`: telefonia interna; `00000000000010`: fornecedores estrangeiros de software sem CNPJ) | regra de qualidade marca (`dq_alertas`); a Gold tira do ranking de fornecedores, porque sem CNPJ não há fornecedor identificável, mas mantém o gasto nas outras tabelas |
| 242 meses de deputado passam da cota mensal | **não** é regra: o saldo da cota acumula ao longo do ano |
| Quem trocou de partido aparece uma vez por partido, sem data | `silver.deputados` tem uma linha por deputado e partido |
| Os deputados que trocaram de partido somam 31% do gasto, e a API não diz quando trocaram | a Gold **não** tem gasto por partido: seria chute. Próximo passo: tópico `/deputados/{id}/historico`, que tem as datas |

## Rodar

O projeto é um Databricks Asset Bundle. O target `dev` grava no catálogo `camara_dev` com 3 meses; o `prod`
grava em `camara` com o ano inteiro.

```powershell
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run -t dev lakehouse_camara_federal_despesas
databricks bundle deploy -t prod
databricks bundle run -t prod lakehouse_camara_federal_despesas
```

Cada execução **reextrai** os meses pedidos e a lista de deputados: a landing guarda todas as versões, e a Silver
usa a mais nova de cada mês. Um mês leva cerca de 2 minutos (uma chamada por deputado); o ano inteiro, cerca de 17.

## Job (`resources/lakehouse_camara_federal_despesas.job.yml`)

```
setup ─┬─ bronze_deputados ── silver_deputados ─┬─ gold
       └─ bronze_despesas ─────────────────────┴─ silver_despesas ─┘
```

| Onde | Parâmetro | Para quê |
|---|---|---|
| Job | `catalogo`, `legislatura`, `ano`, `meses` | valem para todas as tasks; vêm das variáveis do bundle (dev usa `camara_dev` e `1,2,3`, prod usa `camara` e `todos`) |
| Task `bronze_*` | `topico` (`deputados` / `despesas`), `extrair` | o mesmo notebook `01_bronze.py` vira duas tasks |

`silver_despesas` espera também `silver_deputados`, porque uma regra de qualidade confere que todo deputado da
despesa tem cadastro. As tasks de Bronze tentam de novo até 2 vezes (a API às vezes oscila, e tentar de novo é
seguro); o Job tem limite de 2 h.

**Execuções de referência**

| Target | Execução | Resultado |
|---|---|---|
| dev (jan–mar) | [run 600799801780320](https://dbc-b8936182-5138.cloud.databricks.com/jobs/239664008104320/runs/600799801780320) | 6 de 6 tasks com sucesso na 1ª tentativa, em 6 min 19 s; Gold = Silver = R$ 61.132.345,15 |
| prod (ano de 2025) | [run 12383784823946](https://dbc-b8936182-5138.cloud.databricks.com/jobs/34184031709909/runs/12383784823946) | falhou na `silver_despesas` (GUID em `codDocumento`); depois da correção, reparada só nas tasks que falharam; Gold = Silver = R$ 264.147.764,15 nos 12 meses |

## Chaves e credenciais

**A API da Câmara não usa chave**: é pública, e o código não manda nenhum cabeçalho de autenticação (`chamar()` em
`src/01_bronze.py` só envia `Accept: application/json`). A única credencial do projeto é a do **Databricks CLI**,
que fica no perfil do usuário (`~/.databrickscfg`, criado por `databricks auth login`) e **nunca** dentro do
repositório. O `databricks.yml` só tem o endereço do workspace, que não é segredo.

Conferência, nos arquivos atuais **e em todas as versões de todos os commits** (uma chave apagada de um arquivo
continua no histórico):

```bash
P='dapi[0-9a-f]{20,}|ghp_|github_pat_|sk-[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}|-----BEGIN|password|senha|secret|token|api[_-]?key|authorization|bearer'
git grep -n -i -E "$P" -- . ':!README.md' ':!.gitignore'                    # arquivos atuais: nenhum resultado
git log --all -p -- . ':!README.md' ':!.gitignore' | grep -i -E "^[+-].*($P)"  # histórico inteiro: nenhum resultado
```

O README e o `.gitignore` ficam fora da busca só porque citam essas palavras (esta seção). O `.gitignore` bloqueia `.databrickscfg`, `.env`, chaves (`*.pem`, `*.key`) e a pasta `.databricks/` do CLI.

## Repositório e Git folder

- GitHub: https://github.com/ismaelmesquita28-coder/Lakehouse-camara-federal-despesas
- Git folder no Databricks: `/Workspace/Users/<seu usuário>/Lakehouse-camara-federal-despesas`, ligado a este
  repositório pela conta do GitHub vinculada ao workspace (Settings → Linked accounts).

O histórico tem um commit por etapa do projeto (estrutura, landing, Bronze, Silver, qualidade, Gold), feitos ao
longo do trabalho. Para trazer para o workspace o que foi enviado ao GitHub, use **Pull** no Git folder.

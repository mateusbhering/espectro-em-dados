# Espectro em Dados

**Análise da prevalência do Transtorno do Espectro Autista (TEA) no Brasil com os dados do Censo Demográfico 2022 do IBGE, construída como um pipeline medalhão (Bronze → Silver → Gold) no Databricks Free Edition.**

![SQL](https://img.shields.io/badge/SQL-first-1f6feb)
![Databricks](https://img.shields.io/badge/Databricks-Free%20Edition-FF3621?logo=databricks&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-governan%C3%A7a-0b7285)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-tabelas-00ADD4)
![Python](https://img.shields.io/badge/Python-extra%C3%A7%C3%A3o-3776AB?logo=python&logoColor=white)
![Status](https://img.shields.io/badge/status-em%20andamento-f59e0b)

<p align="center">
  <img src="docs/img/arquitetura.svg" alt="Arquitetura do projeto Espectro em Dados: APIs do IBGE, extração em Python, Volume no Unity Catalog, camadas Bronze, Silver e Gold, e próximas etapas" width="100%">
</p>

---

## Sumário

- [Objetivo](#objetivo)
- [Fonte dos dados](#fonte-dos-dados)
- [Arquitetura](#arquitetura)
- [Status das etapas](#status-das-etapas)
- [O que foi feito em cada etapa](#o-que-foi-feito-em-cada-etapa)
- [Modelo de dados (Gold)](#modelo-de-dados-gold)
- [Principais achados](#principais-achados)
- [Qualidade de dados](#qualidade-de-dados)
- [Limitações](#limitações)
- [Como reproduzir](#como-reproduzir)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Tópicos da certificação Databricks Data Analyst Associate](#tópicos-da-certificação-databricks-data-analyst-associate)
- [O que aprendi](#o-que-aprendi)
- [Próximos passos](#próximos-passos)

---

## Objetivo

Responder, com dados oficiais, perguntas como:

- Qual é a prevalência de pessoas **diagnosticadas com TEA** no Brasil, nas regiões, nas UFs e nos municípios?
- Como ela varia por **sexo** e **faixa etária**?
- Há diferenças por **cor ou raça**?
- A população com TEA **frequenta a escola** e **conclui etapas de ensino** na mesma proporção que a população geral?

O projeto também é um **laboratório de estudo** para a certificação **Databricks Certified Data Analyst Associate**. Por isso o trabalho é feito em SQL sempre que possível, e cada notebook explica as decisões técnicas em comentários.

---

## Fonte dos dados

**IBGE: Censo Demográfico 2022. Pessoas com Deficiência e Pessoas Diagnosticadas com Transtorno do Espectro Autista: resultados preliminares da amostra.** Os dados são obtidos pela API do [SIDRA](https://apisidra.ibge.gov.br/).

| Tabela | Conteúdo | Níveis usados |
|---|---|---|
| [10145](https://sidra.ibge.gov.br/tabela/10145) | População residente, total e com TEA, por sexo e grupo de idade | Brasil, Regiões, UFs e municípios |
| [10146](https://sidra.ibge.gov.br/tabela/10146) | Estudantes (6+ anos), total e com TEA, por curso que frequentavam e idade | Brasil, Regiões e UFs |
| [10147](https://sidra.ibge.gov.br/tabela/10147) | População residente, total e com TEA, por cor ou raça | Brasil, Regiões, UFs e municípios |
| [10148](https://sidra.ibge.gov.br/tabela/10148) | Estudantes (6+ anos), total e com TEA, por sexo e idade | Brasil, Regiões e UFs |
| [10149](https://sidra.ibge.gov.br/tabela/10149) | Estudantes (6+ anos), total e com TEA, por cor ou raça e idade | Brasil, Regiões e UFs |
| [10150](https://sidra.ibge.gov.br/tabela/10150) | Taxa de escolarização (6+ anos), geral e com TEA, por sexo e idade | Brasil, Regiões e UFs |
| [10151](https://sidra.ibge.gov.br/tabela/10151) | Taxa de escolarização (6+ anos), geral e com TEA, por cor ou raça e idade | Brasil, Regiões e UFs |
| [10153](https://sidra.ibge.gov.br/tabela/10153) | Pessoas de 25+ anos, total e com TEA, por sexo e nível de instrução | Brasil, Regiões e UFs |

A **dimensão de municípios** (código IBGE, nome, UF, região) vem da [API de Localidades do IBGE](https://servicodados.ibge.gov.br/api/docs/localidades).

> A **população total por município** vem da própria tabela 10145 (variável 93). Assim, numerador e denominador da prevalência saem da mesma fonte.

---

## Arquitetura

Arquitetura **medalhão** no Unity Catalog, no catálogo `espectro`:

```mermaid
flowchart LR
    subgraph IBGE["🌐 IBGE"]
        SIDRA["API SIDRA<br/>8 tabelas do Censo 2022"]
        LOC["API de Localidades<br/>5.571 municípios"]
    end

    subgraph LOCAL["💻 Local · Etapa 1"]
        PY["extract/extrair_sidra.py<br/>Python (biblioteca padrão)"]
        RAW[("data/raw/<br/>11 CSV")]
    end

    subgraph DBX["Databricks Free Edition · Unity Catalog · catálogo espectro"]
        VOL[("Volume<br/>bronze.raw_files")]
        BRZ["🥉 Bronze · Etapa 2<br/>11 tabelas STRING<br/>read_files / COPY INTO"]
        SLV["🥈 Silver · Etapa 3<br/>2 dimensões + 10 fatos<br/>UDFs · dedup · COMMENT · PK"]
        GLD["🥇 Gold · Etapa 4<br/>11 tabelas analíticas<br/>prevalência · rankings"]
    end

    subgraph USO["📊 Consumo"]
        DASH["AI/BI Dashboard<br/>Etapa 7"]
        README["README / portfólio<br/>Etapa 8"]
    end

    SIDRA --> PY
    LOC --> PY
    PY --> RAW
    RAW -- "upload (CLI)" --> VOL
    VOL --> BRZ --> SLV --> GLD
    GLD --> DASH
    GLD --> README

    SLV -- "clone → espectro.lab" --> DELTA["⏱️ Delta · Etapa 5<br/>history · time travel<br/>restore · clone"]
    GOV["🔐 Governança · Etapa 6<br/>tags · views · grants"] -.-> GLD

    classDef bronze fill:#7a4a24,stroke:#e09a5b,color:#fff
    classDef silver fill:#4b5563,stroke:#dde3ea,color:#fff
    classDef gold fill:#7a5c0a,stroke:#f5cf5b,color:#fff
    classDef plan fill:#111827,stroke:#64748b,color:#cbd5e1,stroke-dasharray: 5 5
    class BRZ bronze
    class SLV silver
    class GLD gold
    classDef delta fill:#0e4f5c,stroke:#00ADD4,color:#fff
    class DELTA delta
    class DASH,GOV plan
```

| Camada | Papel | Princípio |
|---|---|---|
| **Bronze** | Cópia fiel dos arquivos da fonte | Nenhum tratamento: tudo `STRING`, com duplicatas e símbolos do IBGE, mais colunas de linhagem |
| **Silver** | Dado limpo e confiável | Nomes em snake_case, tipos corretos, símbolos tratados, deduplicação, documentação e testes |
| **Gold** | Dado pronto para responder perguntas | Uma tabela por pergunta de negócio, com métricas calculadas e comentadas |

---

## Status das etapas

| # | Etapa | Entregável | Status |
|---|---|---|---|
| 1 | Extração | [`extract/extrair_sidra.py`](extract/extrair_sidra.py) | ✅ Concluída |
| 2 | Bronze | [`notebooks/01_bronze.sql`](notebooks/01_bronze.sql) | ✅ Concluída |
| 3 | Silver | [`notebooks/02_silver.sql`](notebooks/02_silver.sql) | ✅ Concluída |
| 4 | Gold | [`notebooks/03_gold.sql`](notebooks/03_gold.sql) | ✅ Concluída |
| 5 | Delta na prática | [`notebooks/04_delta.sql`](notebooks/04_delta.sql) | ✅ Concluída |
| 6 | Governança | `notebooks/05_governanca.sql` | ⏳ Planejada |
| 7 | AI/BI Dashboard | `dashboard/` | ⏳ Planejada |
| 8 | README de portfólio | este arquivo | 🚧 Em andamento |

---

## O que foi feito em cada etapa

### 1. Extração (local, Python)

- Descoberta das tabelas pelo catálogo de agregados do IBGE: 12 tabelas sobre autismo, das quais 8 foram selecionadas.
- Download pela API do SIDRA com **fatiamento por Grande Região**, porque a API devolve no máximo 100 mil valores por chamada.
- Os CSVs são salvos **sem nenhum tratamento**. Os metadados oficiais e o dicionário de colunas ficam em `data/raw/sidra/_metadados/`.
- Novas tentativas com espera crescente (*backoff*) em erros de rede ou 5xx. Erros 4xx falham na hora.

### 2. Bronze

- Catálogo `espectro`, schemas `bronze`, `silver` e `gold`, e um **Volume** (`raw_files`) para os CSVs.
- **`read_files` + CTAS** nas 10 tabelas do SIDRA e **`COPY INTO`** na dimensão de municípios, para comparar as duas abordagens:

  | | `read_files` + CTAS | `COPY INTO` |
  |---|---|---|
  | Natureza | Função que lê arquivos como tabela | Comando de carga incremental |
  | Reexecução | Recria tudo | Idempotente: pula arquivos já carregados (e nem cria versão nova) |
  | Uso típico | Carga completa e exploração | Pasta que recebe arquivos novos |

- `inferSchema => false`: tudo `STRING`, para que o símbolo `-` do IBGE não vire `NULL` em silêncio.
- Colunas de linhagem: `_source_file` (via `_metadata.file_path`) e `_ingested_at`.

### 3. Silver

- **3 SQL UDFs**: `fn_valor_ibge` (convenção de símbolos do IBGE), `fn_nivel_territorial` e `fn_idade_inicial`.
- Tratamento dos símbolos do IBGE:

  | Símbolo | Significado | Tratamento |
  |---|---|---|
  | `-` | Zero absoluto | `0`. Mas um percentual com denominador zero vira `NULL` (0 ÷ 0 é indefinido) |
  | `0`, `0.0` | Zero por arredondamento | Mantido |
  | `..`, `...`, `X` | Não se aplica, indisponível, sigilo | `NULL` |
  | Desconhecido | — | **Erro** (*fail fast*) |

- Pivot do formato longo para o largo (`MAX(CASE WHEN ...)` com `GROUP BY ALL`, e a cláusula `PIVOT`).
- Deduplicação com `QUALIFY ROW_NUMBER()`: a API devolveu 1.134 linhas repetidas na tabela 10147.
- Dimensões `dim_municipio` e `dim_uf` com **PRIMARY KEY informativa**.
- `COMMENT ON` em **todas** as tabelas e colunas.

### 4. Gold

- 11 tabelas analíticas (ver [modelo de dados](#modelo-de-dados-gold)).
- Prevalência recalculada a partir das contagens, com 2 casas decimais.
- **Window functions**: `RANK`, `DENSE_RANK`, `ROW_NUMBER` (com desempate determinístico), `NTILE`, `PERCENT_RANK`, `SUM() OVER` e `MAX() OVER` para participações.
- `try_divide`, `max_by`/`min_by`, `QUALIFY`, `UNION ALL`, subconsultas escalares.
- Ranking de municípios **por porte populacional**, para comparações justas.
- Nove consultas (A1 a A9) que sustentam os [principais achados](#principais-achados).

### 5. Delta na prática

- Laboratório isolado: `DEEP CLONE` da `silver.pop_tea_municipio_sexo` no schema `espectro.lab`. Nenhuma tabela do pipeline é alterada.
- Erros simulados (`UPDATE` em MG, `DELETE` de um sexo inteiro, `INSERT` de linha de teste), investigados com `DESCRIBE HISTORY` (`operationParameters`, `operationMetrics`) e **time travel** (`VERSION AS OF`, `@v`, `TIMESTAMP AS OF`).
- `EXCEPT` entre versões para achar exatamente as linhas que entraram e saíram.
- Duas formas de recuperar dados:

  | | Time travel + `MERGE INTO` | `RESTORE TABLE` |
  |---|---|---|
  | Alcance | Só as linhas escolhidas | A tabela inteira |
  | Quando usar | Houve escritas corretas depois do erro | Tudo depois do erro pode ser descartado |
  | Histórico | Nova versão (`MERGE`) | Nova versão (`RESTORE`); as versões antigas continuam lá |

- `DEEP CLONE` vs `SHALLOW CLONE`: o deep copiou os arquivos (1 arquivo, ~148 KB), o shallow copiou **0**. Apagar dados no clone não afetou a origem.
- `VACUUM ... DRY RUN` e as retenções (`deletedFileRetentionDuration` 7 dias, `logRetentionDuration` 30 dias), que limitam o time travel.
- Comportamentos descobertos na prática, no serverless:
  - **Auto compaction:** o Databricks rodou `OPTIMIZE` sozinho (`auto: true`) depois do `UPDATE` e do `DELETE`, ocupando números de versão, mesmo com `delta.autoOptimize.autoCompact = false`. Lição: **conferir o histórico antes de usar um número de versão**.
  - **Deletion vectors:** o `DELETE` de 5.570 linhas não reescreveu nenhum arquivo; as linhas foram apenas marcadas como apagadas.
  - `TIMESTAMP AS OF` não aceita variáveis e falha com um horário posterior à última versão.

---

## Modelo de dados (Gold)

| Tabela | Grão | Pergunta que responde |
|---|---|---|
| `kpis_brasil` | 1 linha | Números-chave do país |
| `prevalencia_regiao` | Brasil + 5 regiões | Variação regional |
| `prevalencia_uf` | 27 UFs | Ranking de UFs, razão homem/mulher, diferença para o Brasil |
| `prevalencia_municipio` | 5.570 municípios | Prevalência local, porte e diferença para a UF |
| `ranking_municipios` | 5.570 municípios | Posição nacional, na UF e no porte; decil e percentil |
| `piramide_etaria_tea` | território × sexo × idade | Pirâmide etária da população com TEA |
| `prevalencia_sexo_idade` | território × idade | Pico de prevalência por idade, razão homem/mulher |
| `prevalencia_cor_raca` | território × cor ou raça | Prevalência e índice de representatividade |
| `escolarizacao_tea_vs_geral` | território × (sexo ou cor) × idade | Frequência escolar: TEA vs geral |
| `instrucao_tea_vs_geral` | território × sexo × nível | Nível de instrução (25+): TEA vs geral |
| `estudantes_tea_curso` | território × curso | Etapas de ensino dos estudantes com TEA |

Todas as colunas têm comentário no Unity Catalog (`DESCRIBE TABLE EXTENDED` ou Catalog Explorer).

---

## Principais achados

> ✍️ **Para preencher.** Cada achado deve vir de uma consulta da **seção 11 do notebook [`03_gold.sql`](notebooks/03_gold.sql)**. Regra do projeto: nenhum número sem a consulta que o comprove.

1. **Panorama nacional** (consulta A1): `[N]` pessoas diagnosticadas com TEA, prevalência de `[X]%` da população.
2. **Sexo** (A1, A4): a prevalência entre homens é `[X]%` e entre mulheres `[Y]%`, uma razão de `[R]`. `[Comente como a razão muda com a idade.]`
3. **Idade** (A4): o pico de prevalência está no grupo `[faixa]` (`[X]%`). `[Interprete: diagnóstico mais frequente nas gerações mais novas?]`
4. **Regiões e UFs** (A2, A3): maior prevalência em `[UF]` (`[X]%`) e menor em `[UF]` (`[Y]%`). Entre as regiões, `[comentário]`.
5. **Municípios** (A8, A9): entre os municípios com mais de 100 mil habitantes, destacam-se `[municípios]`. A dispersão da prevalência `[diminui/aumenta]` com o porte: `[comentário sobre estimativas em municípios pequenos]`.
6. **Cor ou raça** (A5): `[grupo]` tem índice de representatividade `[X]` e `[grupo]` tem `[Y]`. `[Cuidado: pode refletir acesso ao diagnóstico.]`
7. **Escolarização** (A6): na faixa de 6 a 14 anos, a taxa de escolarização da população com TEA é `[X]%`, contra `[Y]%` na população geral. `[Comente as demais faixas e o efeito de composição na linha Total.]`
8. **Instrução** (A7): entre adultos de 25+ anos com TEA, `[X]%` estão em "sem instrução e fundamental incompleto", contra `[Y]%` na população geral.

<!-- Depois da Etapa 7, adicione aqui prints do dashboard (pasta docs/img/). -->

---

## Qualidade de dados

Testes automatizados em SQL nos notebooks Silver e Gold:

| Teste | O que verifica |
|---|---|
| Contagem de linhas | Cada tabela tem exatamente territórios × categorias |
| Unicidade de chave | A PK é informativa no Unity Catalog, então a unicidade é verificada por teste |
| Nulos inesperados | Contagens de pessoas nunca nulas; percentuais nulos só com denominador zero |
| Consistência entre arquivos | A soma dos municípios bate com o total do Brasil (exata para a população do universo; ±1 para a estimativa de TEA da amostra) |
| Órfãos | Todo município do Censo existe na dimensão. Boa Esperança do Norte (MT), instalado após 2022, está na dimensão mas não no Censo. |
| Percentual oficial vs recalculado | Diferenças de no máximo ±0,1 ponto, por arredondamento |
| Distribuições | Participações somam 100% por território |

---

## Limitações

- **Diagnóstico autodeclarado.** O Censo pergunta se a pessoa já foi **diagnosticada** com autismo por profissional de saúde. Ele mede diagnóstico declarado, não a ocorrência real do TEA. Diferenças entre grupos podem refletir **acesso ao diagnóstico**.
- **Resultados preliminares da amostra.** Os números de TEA são **estimativas** de uma amostra expandida e podem ser revisados pelo IBGE. Em **municípios pequenos**, a incerteza é maior.
- **Sem série histórica.** A pergunta sobre autismo apareceu pela primeira vez em 2022. Não há como comparar com censos anteriores.
- **Somas não fecham exatamente.** As estimativas são arredondadas em cada recorte (ex.: homens + mulheres pode diferir do total em ±1).
- **Efeito de composição.** A população com TEA é mais jovem que a geral. Comparações agregadas (ex.: taxa de escolarização "Total") podem enganar; compare dentro da mesma faixa etária.
- **Taxas sem denominador.** Nas tabelas de taxa de escolarização (10150 e 10151), o símbolo `-` foi tratado como 0, porque não é possível distinguir "taxa zero" de "grupo vazio".

---

## Como reproduzir

**Pré-requisitos:** Python 3.9+, uma conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition) e, opcionalmente, a [Databricks CLI](https://docs.databricks.com/dev-tools/cli/).

```bash
# 1. Extração (gera data/raw/, ~25 MB, sem dependências externas)
python extract/extrair_sidra.py

# 2. Upload dos CSVs para o Volume (ou pela interface: Catalog > Volume > Upload)
databricks fs mkdir dbfs:/Volumes/espectro/bronze/raw_files/sidra       --profile <perfil>
databricks fs mkdir dbfs:/Volumes/espectro/bronze/raw_files/localidades --profile <perfil>
databricks fs cp -r data/raw/sidra       dbfs:/Volumes/espectro/bronze/raw_files/sidra       --overwrite --profile <perfil>
databricks fs cp -r data/raw/localidades dbfs:/Volumes/espectro/bronze/raw_files/localidades --overwrite --profile <perfil>

# 3. Importar os notebooks
databricks workspace import /Users/<seu-usuario>/espectro-em-dados/01_bronze \
  --file notebooks/01_bronze.sql --language SQL --format SOURCE --profile <perfil>
# (repita para 02_silver e 03_gold)
```

Depois, execute os notebooks **em ordem** (`01_bronze` → `02_silver` → `03_gold`) num **SQL Warehouse** ou em **Serverless**.

> O `01_bronze` cria o catálogo e o Volume. Se você fizer o upload pela interface, rode as primeiras células antes de enviar os arquivos.

---

## Estrutura do repositório

```
espectro-em-dados/
├── extract/
│   └── extrair_sidra.py          # Etapa 1: download das APIs do IBGE
├── data/raw/                     # CSVs gerados (fora do git) + metadados versionados
│   ├── sidra/_metadados/
│   └── localidades/
├── notebooks/
│   ├── 01_bronze.sql             # Etapa 2
│   ├── 02_silver.sql             # Etapa 3
│   ├── 03_gold.sql               # Etapa 4
│   ├── 04_delta.sql              # Etapa 5
│   └── 05_governanca.sql         # Etapa 6 (planejada)
├── dashboard/                    # Etapa 7 (planejada)
├── docs/img/
│   └── arquitetura.svg           # diagrama do projeto
└── README.md
```

Os notebooks estão no formato *source* do Databricks (`-- Databricks notebook source`). Ao importar, as células e a formatação Markdown são preservadas.

---

## Tópicos da certificação Databricks Data Analyst Associate

| Tópico | Onde aparece |
|---|---|
| Unity Catalog: namespace de 3 níveis, objetos managed, Volumes | Bronze |
| Ingestão: `read_files`, `COPY INTO`, upload de arquivos, CTAS | Bronze |
| Delta Lake: `DESCRIBE HISTORY` / `DETAIL`, versões | Bronze, Etapa 5 |
| SQL: CTEs, `CASE`, `PIVOT`, `GROUP BY ALL`, joins (incluindo `LEFT ANTI`) | Silver, Gold |
| Window functions e `QUALIFY` | Silver, Gold |
| SQL UDFs | Silver |
| Documentação: `COMMENT ON`, `information_schema`, PK/FK informativas | Silver, Gold |
| Qualidade de dados e boas práticas analíticas | Silver, Gold |
| Time travel, `RESTORE`, `CLONE`, `MERGE INTO`, `VACUUM` | Etapa 5 |
| Governança: tags, views, dynamic views, `GRANT` | Etapa 6 |
| AI/BI Dashboards: datasets, visualizações, filtros | Etapa 7 |

---

## O que aprendi

> ✍️ **Rascunho.** Edite com suas palavras.

- **Separar ingestão de tratamento** vale a pena: com a Bronze fiel à fonte, mudar uma regra da Silver não exige baixar tudo de novo.
- **Nem todo `-` é zero.** Conhecer a convenção de símbolos da fonte, e o caso do denominador zero, muda o resultado das análises.
- **Fail fast > silêncio.** Usar `CAST` em vez de `try_cast` na limpeza faz o pipeline quebrar diante de um valor inesperado, em vez de produzir números errados.
- **Constraints no Unity Catalog são informativas.** PK documenta e ajuda o otimizador, mas quem garante a unicidade são os testes.
- **Ordem de execução do SQL** explica por que o `WHERE` não filtra window functions, e quando usar `QUALIFY` ou uma CTE.
- **Universo vs amostra:** totais do universo fecham exatamente; estimativas da amostra têm arredondamento e incerteza, maior em recortes pequenos.
- **A escolha do JOIN é uma decisão analítica**, não só técnica (ex.: incluir ou não um município sem dados).
- **Time travel é rede de segurança, não backup.** `RESTORE` não apaga o histórico, mas o `VACUUM` apaga os arquivos que tornam as versões antigas consultáveis.
- **Nunca assuma o número de uma versão.** A plataforma pode inserir versões por conta própria (`OPTIMIZE` automático); o `DESCRIBE HISTORY` é a fonte da verdade.
- `[Acrescente o que você aprendeu nas etapas 6 e 7.]`

---

## Próximos passos

- [x] **Etapa 5: Delta na prática.** `DESCRIBE HISTORY`, time travel (`VERSION AS OF` / `TIMESTAMP AS OF`), `RESTORE` e `CLONE` (deep vs shallow) numa cópia de uma tabela Silver.
- [ ] **Etapa 6: Governança.** Tags do Unity Catalog, view agregada para compartilhamento, dynamic view com `is_account_group_member()` e exemplos de `GRANT`/`SHOW GRANTS`.
- [ ] **Etapa 7: AI/BI Dashboard.** Especificação, passo a passo na interface e páginas *Panorama* (KPIs, mapa por UF, ranking), *Perfil* (pirâmide etária, sexo, cor ou raça) e *Educação*.
- [ ] **Etapa 8: README.** Preencher os achados, adicionar prints do dashboard e finalizar "O que aprendi".
- [ ] *Opcionais:* Job no Lakeflow encadeando os notebooks, metric view para "prevalência", alerta SQL nos testes de qualidade.

---

<sub>Dados: IBGE, Censo Demográfico 2022 (dados públicos). Projeto de estudo e portfólio, sem vínculo com o IBGE ou com a Databricks.</sub>

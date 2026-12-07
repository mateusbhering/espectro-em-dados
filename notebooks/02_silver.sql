-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 02 · Silver — limpeza, tipagem e documentação
-- MAGIC
-- MAGIC A Silver transforma o dado cru da Bronze em dado **confiável e fácil de usar**:
-- MAGIC
-- MAGIC | Problema na Bronze | Solução na Silver |
-- MAGIC |---|---|
-- MAGIC | Colunas com nomes da API (`NC`, `D1C`, `V`…) | Nomes descritivos em **snake_case** |
-- MAGIC | Tudo `STRING` | Tipos corretos: `BIGINT` (pessoas), `DECIMAL` (percentuais), `STRING` (códigos) |
-- MAGIC | Símbolos do IBGE (`-`) no lugar de números | Convertidos para **0** ou **NULL**, conforme o significado |
-- MAGIC | Formato "longo": uma linha por variável | Formato "largo": **uma coluna por variável** (pivot) |
-- MAGIC | 1.134 linhas duplicadas na tabela 10147 | **Deduplicação** com `QUALIFY ROW_NUMBER()` |
-- MAGIC | Nenhuma documentação | `COMMENT ON` em tabelas e colunas, e **chaves primárias** nas dimensões |
-- MAGIC
-- MAGIC **Pré-requisito:** notebook `01_bronze` executado. **Compute:** Serverless ou SQL Warehouse.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. O que aprendemos explorando a Bronze (e que guia as decisões)
-- MAGIC
-- MAGIC **Símbolos do IBGE.** A convenção oficial é:
-- MAGIC
-- MAGIC | Símbolo | Significado oficial | Tratamento |
-- MAGIC |---|---|---|
-- MAGIC | `-` | Dado numérico igual a zero, **não resultante de arredondamento** | `0` (com uma exceção, abaixo) |
-- MAGIC | `0`, `0.0` | Zero **resultante de arredondamento** (o valor real é > 0, mas pequeno) | mantém o número |
-- MAGIC | `..` | Não se aplica dado numérico | `NULL` |
-- MAGIC | `...` | Dado numérico não disponível | `NULL` |
-- MAGIC | `X` | Dado omitido para não identificar o informante (sigilo) | `NULL` |
-- MAGIC
-- MAGIC Nos nossos arquivos **só aparece `-`**, mas a função de limpeza trata todos. Assim o pipeline continua correto se o IBGE publicar uma revisão com `X` ou `...`.
-- MAGIC
-- MAGIC **A exceção do percentual.** Na tabela 10147 por município há 3.543 casos em que a população do grupo é zero (ex.: nenhuma pessoa amarela num município pequeno). Nesses casos o IBGE também publica `-` no percentual. Mas 0 ÷ 0 **não é 0%, é indefinido**. Regra adotada:
-- MAGIC - percentual com `-` e denominador **> 0** → `0`;
-- MAGIC - percentual com denominador **= 0** → `NULL`.
-- MAGIC
-- MAGIC Isso importa: uma média de percentuais com zeros falsos sairia artificialmente baixa.
-- MAGIC
-- MAGIC **Universo vs. amostra.** A população total vem do **universo** (todos foram contados), e Homens + Mulheres batem exatamente com o Total. Já as pessoas com TEA vêm da **amostra**: são estimativas expandidas e arredondadas em cada recorte, então as somas podem diferir em ±1 pessoa e o percentual do IBGE em ±0,1 ponto do recalculado. Por isso as validações no fim usam tolerância.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Funções SQL (UDFs) de limpeza
-- MAGIC
-- MAGIC Uma **SQL UDF** (função definida pelo usuário, escrita em SQL) encapsula uma regra para ser reutilizada em todas as tabelas. Ela é um objeto do Unity Catalog (`catálogo.schema.função`), então tem dono, permissões e comentário como uma tabela.
-- MAGIC
-- MAGIC Por que SQL UDF e não Python UDF? A SQL UDF é "expandida" dentro da consulta pelo otimizador, sem custo extra. Uma Python UDF exige mandar os dados para um processo Python, o que é bem mais lento.
-- MAGIC
-- MAGIC **Decisão de projeto em `fn_valor_ibge`:** usamos `CAST`, não `try_cast`. Se aparecer um símbolo desconhecido, a consulta **falha** em vez de transformá-lo silenciosamente em `NULL`. É o princípio *fail fast*: melhor um erro visível do que um número errado no dashboard.

-- COMMAND ----------

CREATE OR REPLACE FUNCTION espectro.silver.fn_valor_ibge(valor STRING)
RETURNS DECIMAL(18, 2)
COMMENT 'Converte o valor textual do SIDRA em número aplicando a convenção de símbolos do IBGE: "-" = 0 (zero absoluto); "..", "...", "X" = NULL. Valor não numérico desconhecido gera erro (fail fast).'
RETURN CASE
  WHEN valor = '-'                  THEN 0      -- zero absoluto
  WHEN valor IN ('..', '...', 'X')  THEN NULL   -- não se aplica / indisponível / sigilo
  ELSE CAST(valor AS DECIMAL(18, 2))            -- erro se não for número: de propósito
END;

-- COMMAND ----------

CREATE OR REPLACE FUNCTION espectro.silver.fn_nivel_territorial(cod_nivel STRING)
RETURNS STRING
COMMENT 'Traduz o código de nível territorial do SIDRA (coluna NC) para texto.'
RETURN CASE cod_nivel
  WHEN '1' THEN 'Brasil'
  WHEN '2' THEN 'Grande Região'
  WHEN '3' THEN 'UF'
  WHEN '6' THEN 'Município'
END;

-- COMMAND ----------

CREATE OR REPLACE FUNCTION espectro.silver.fn_idade_inicial(grupo_idade STRING)
RETURNS INT
COMMENT 'Extrai a idade inicial de um grupo etário do IBGE ("10 a 14 anos" -> 10, "100 anos ou mais" -> 100). Retorna NULL para "Total". Útil para ordenar faixas etárias.'
RETURN CAST(NULLIF(regexp_extract(grupo_idade, '^([0-9]+)', 1), '') AS INT);

-- COMMAND ----------

-- Testando as funções antes de usar. Teste pequeno, resultado previsível.
SELECT
  espectro.silver.fn_valor_ibge('-')          AS traco,        -- 0.00
  espectro.silver.fn_valor_ibge('X')          AS sigilo,       -- NULL
  espectro.silver.fn_valor_ibge('1.3')        AS numero,       -- 1.30
  espectro.silver.fn_nivel_territorial('3')   AS nivel,        -- UF
  espectro.silver.fn_idade_inicial('10 a 14 anos')     AS idade_10,   -- 10
  espectro.silver.fn_idade_inicial('100 anos ou mais') AS idade_100,  -- 100
  espectro.silver.fn_idade_inicial('Total')            AS idade_total; -- NULL

-- Experimente: SELECT espectro.silver.fn_valor_ibge('abc');  -> erro de CAST (fail fast)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Dimensões
-- MAGIC
-- MAGIC ### 3.1 `dim_municipio`
-- MAGIC - **Código do município como `STRING`** de 7 dígitos (`lpad` garante os zeros à esquerda). Código é **identificador**, não quantidade: não faz sentido somar códigos, e como texto não se perdem zeros à esquerda.
-- MAGIC - Incluímos o **código de 6 dígitos** (sem o dígito verificador), usado em bases do DATASUS e em vários mapas. Facilita cruzamentos futuros.
-- MAGIC - Mantemos as **regiões geográficas imediata e intermediária** (divisão atual do IBGE, de 2017) e descartamos meso e microrregião (divisão antiga).
-- MAGIC - A dimensão tem **5.571** municípios e o Censo **5.570**: Boa Esperança do Norte (MT) foi instalado depois de 2022. A dimensão fica completa; quem decide como tratar a diferença é a análise (Gold).

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.silver.dim_municipio AS
SELECT
  lpad(`municipio-id`, 7, '0')                AS cod_municipio,
  left(lpad(`municipio-id`, 7, '0'), 6)       AS cod_municipio_6,
  `municipio-nome`                            AS nome_municipio,
  `UF-id`                                     AS cod_uf,
  `UF-sigla`                                  AS sigla_uf,
  `UF-nome`                                   AS nome_uf,
  `regiao-id`                                 AS cod_regiao,
  `regiao-sigla`                              AS sigla_regiao,
  `regiao-nome`                               AS nome_regiao,
  `regiao-intermediaria-id`                   AS cod_regiao_intermediaria,
  `regiao-intermediaria-nome`                 AS nome_regiao_intermediaria,
  `regiao-imediata-id`                        AS cod_regiao_imediata,
  `regiao-imediata-nome`                      AS nome_regiao_imediata
FROM espectro.bronze.ibge_municipios;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3.2 `dim_uf`
-- MAGIC Derivada da `dim_municipio` com `SELECT DISTINCT`. As tabelas por UF (níveis Brasil/Região/UF) vão se ligar a ela pelo `cod_uf`.

-- COMMAND ----------

CREATE OR REPLACE TABLE espectro.silver.dim_uf AS
SELECT DISTINCT
  cod_uf, sigla_uf, nome_uf, cod_regiao, sigla_regiao, nome_regiao
FROM espectro.silver.dim_municipio;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3.3 Chaves primárias (informativas)
-- MAGIC No Unity Catalog, `PRIMARY KEY` e `FOREIGN KEY` são **informativas**: o Databricks **não impede** valores duplicados. Para que servem, então?
-- MAGIC - **Documentam** o modelo: quem lê a tabela sabe qual é a chave.
-- MAGIC - O **Genie** e o AI/BI usam as relações para entender como juntar tabelas.
-- MAGIC - O **otimizador** pode usá-las em algumas consultas.
-- MAGIC
-- MAGIC A coluna precisa ser `NOT NULL` antes de virar PK. Como a constraint não garante unicidade, nós mesmos conferimos isso na seção de validação.
-- MAGIC
-- MAGIC > `CREATE OR REPLACE TABLE` recria a tabela **sem** constraints e comentários. Por isso este notebook sempre aplica PK e `COMMENT ON` **depois** de criar as tabelas, e pode ser rodado de novo do início ao fim.

-- COMMAND ----------

ALTER TABLE espectro.silver.dim_municipio ALTER COLUMN cod_municipio SET NOT NULL;
ALTER TABLE espectro.silver.dim_municipio ADD CONSTRAINT pk_dim_municipio PRIMARY KEY (cod_municipio);

ALTER TABLE espectro.silver.dim_uf ALTER COLUMN cod_uf SET NOT NULL;
ALTER TABLE espectro.silver.dim_uf ADD CONSTRAINT pk_dim_uf PRIMARY KEY (cod_uf);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Tabelas de fatos: população com TEA
-- MAGIC
-- MAGIC ### O padrão de transformação (repetido em todas as tabelas)
-- MAGIC ```
-- MAGIC base      → renomeia colunas, aplica fn_valor_ibge no valor            (1 linha por variável)
-- MAGIC pivotado  → transforma variáveis em colunas com MAX(CASE WHEN ...)   (1 linha por recorte)
-- MAGIC final     → tipa (BIGINT/DECIMAL) e aplica a regra do denominador zero
-- MAGIC ```
-- MAGIC
-- MAGIC **Pivot com `MAX(CASE WHEN ...)`:** para cada recorte (município + sexo, por exemplo) existem 3 linhas, uma por variável. O `CASE` coloca o valor na coluna certa e deixa `NULL` nas outras. O `MAX` junta as 3 linhas em 1 (ignora `NULL`).
-- MAGIC
-- MAGIC **`GROUP BY ALL`:** atalho do Databricks SQL que agrupa por todas as colunas que não são agregações. Evita repetir a lista de colunas (e esquecer alguma).

-- COMMAND ----------

-- 10145 (municípios): população total e com TEA por sexo
CREATE OR REPLACE TABLE espectro.silver.pop_tea_municipio_sexo AS
WITH base AS (
  SELECT
    lpad(D1C, 7, '0')                     AS cod_municipio,
    D4N                                   AS sexo,
    D2C                                   AS cod_variavel,
    espectro.silver.fn_valor_ibge(V)      AS valor
  FROM espectro.bronze.sidra_10145_municipios
),
pivotado AS (
  SELECT
    cod_municipio,
    sexo,
    MAX(CASE WHEN cod_variavel = '93'    THEN valor END) AS populacao_residente,
    MAX(CASE WHEN cod_variavel = '13267' THEN valor END) AS populacao_tea,
    MAX(CASE WHEN cod_variavel = '13408' THEN valor END) AS pct_tea_ibge
  FROM base
  GROUP BY ALL
)
SELECT
  cod_municipio,
  left(cod_municipio, 2)                        AS cod_uf,   -- os 2 primeiros dígitos do código são a UF
  sexo,
  CAST(populacao_residente AS BIGINT)           AS populacao_residente,
  CAST(populacao_tea       AS BIGINT)           AS populacao_tea,
  CAST(CASE WHEN populacao_residente = 0 THEN NULL ELSE pct_tea_ibge END AS DECIMAL(5, 1)) AS pct_tea_ibge
FROM pivotado;

-- COMMAND ----------

-- 10145 (Brasil/Regiões/UFs): população total e com TEA por sexo e grupo de idade
CREATE OR REPLACE TABLE espectro.silver.pop_tea_territorio_sexo_idade AS
WITH base AS (
  SELECT
    espectro.silver.fn_nivel_territorial(NC) AS nivel_territorial,
    D1C                                      AS cod_territorio,
    D1N                                      AS nome_territorio,
    D4N                                      AS sexo,
    D5N                                      AS grupo_idade,
    D2C                                      AS cod_variavel,
    espectro.silver.fn_valor_ibge(V)         AS valor
  FROM espectro.bronze.sidra_10145_brasil_regioes_ufs
),
pivotado AS (
  SELECT
    nivel_territorial, cod_territorio, nome_territorio, sexo, grupo_idade,
    MAX(CASE WHEN cod_variavel = '93'    THEN valor END) AS populacao_residente,
    MAX(CASE WHEN cod_variavel = '13267' THEN valor END) AS populacao_tea,
    MAX(CASE WHEN cod_variavel = '13408' THEN valor END) AS pct_tea_ibge
  FROM base
  GROUP BY ALL
)
SELECT
  nivel_territorial, cod_territorio, nome_territorio, sexo, grupo_idade,
  espectro.silver.fn_idade_inicial(grupo_idade) AS idade_inicial,
  CAST(populacao_residente AS BIGINT)           AS populacao_residente,
  CAST(populacao_tea       AS BIGINT)           AS populacao_tea,
  CAST(CASE WHEN populacao_residente = 0 THEN NULL ELSE pct_tea_ibge END AS DECIMAL(5, 1)) AS pct_tea_ibge
FROM pivotado;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Deduplicação com `QUALIFY ROW_NUMBER()`
-- MAGIC A Bronze da 10147 por município tem 1.134 linhas repetidas (defeito da API). Para remover:
-- MAGIC 1. `ROW_NUMBER() OVER (PARTITION BY <chave> ORDER BY ...)` numera as linhas **dentro de cada grupo com a mesma chave**: 1, 2, 3...
-- MAGIC 2. `QUALIFY` filtra pelo resultado de uma window function, como um `WHERE` que roda depois dela. Ficamos só com a linha 1 de cada chave.
-- MAGIC
-- MAGIC Sem o `QUALIFY`, precisaríamos de uma subconsulta: `SELECT * FROM (SELECT ..., ROW_NUMBER() ... AS rn) WHERE rn = 1`.
-- MAGIC
-- MAGIC > Neste caso o `MAX` do pivot até "esconderia" as duplicatas, porque linhas iguais dão o mesmo `MAX`. Mas se alguém trocar o `MAX` por `SUM`, os valores dobrariam. **Deduplicar explicitamente** deixa a intenção clara e o código seguro.

-- COMMAND ----------

-- 10147 (municípios): população total e com TEA por cor ou raça — COM deduplicação
CREATE OR REPLACE TABLE espectro.silver.pop_tea_municipio_cor_raca AS
WITH dedup AS (
  SELECT *
  FROM espectro.bronze.sidra_10147_municipios
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY NC, D1C, D2C, D3C, D4C   -- chave natural: território + variável + ano + categoria
    ORDER BY _ingested_at                 -- critério de desempate (aqui as linhas são idênticas)
  ) = 1
),
base AS (
  SELECT
    lpad(D1C, 7, '0')                     AS cod_municipio,
    D4N                                   AS cor_raca,
    D2C                                   AS cod_variavel,
    espectro.silver.fn_valor_ibge(V)      AS valor
  FROM dedup
),
pivotado AS (
  SELECT
    cod_municipio, cor_raca,
    MAX(CASE WHEN cod_variavel = '93'    THEN valor END) AS populacao_residente,
    MAX(CASE WHEN cod_variavel = '13267' THEN valor END) AS populacao_tea,
    MAX(CASE WHEN cod_variavel = '13408' THEN valor END) AS pct_tea_ibge
  FROM base
  GROUP BY ALL
)
SELECT
  cod_municipio,
  left(cod_municipio, 2)                        AS cod_uf,
  cor_raca,
  CAST(populacao_residente AS BIGINT)           AS populacao_residente,
  CAST(populacao_tea       AS BIGINT)           AS populacao_tea,
  CAST(CASE WHEN populacao_residente = 0 THEN NULL ELSE pct_tea_ibge END AS DECIMAL(5, 1)) AS pct_tea_ibge
FROM pivotado;

-- COMMAND ----------

-- 10147 (Brasil/Regiões/UFs): população total e com TEA por cor ou raça
CREATE OR REPLACE TABLE espectro.silver.pop_tea_territorio_cor_raca AS
WITH base AS (
  SELECT
    espectro.silver.fn_nivel_territorial(NC) AS nivel_territorial,
    D1C                                      AS cod_territorio,
    D1N                                      AS nome_territorio,
    D4N                                      AS cor_raca,
    D2C                                      AS cod_variavel,
    espectro.silver.fn_valor_ibge(V)         AS valor
  FROM espectro.bronze.sidra_10147_brasil_regioes_ufs
),
pivotado AS (
  SELECT
    nivel_territorial, cod_territorio, nome_territorio, cor_raca,
    MAX(CASE WHEN cod_variavel = '93'    THEN valor END) AS populacao_residente,
    MAX(CASE WHEN cod_variavel = '13267' THEN valor END) AS populacao_tea,
    MAX(CASE WHEN cod_variavel = '13408' THEN valor END) AS pct_tea_ibge
  FROM base
  GROUP BY ALL
)
SELECT
  nivel_territorial, cod_territorio, nome_territorio, cor_raca,
  CAST(populacao_residente AS BIGINT)           AS populacao_residente,
  CAST(populacao_tea       AS BIGINT)           AS populacao_tea,
  CAST(CASE WHEN populacao_residente = 0 THEN NULL ELSE pct_tea_ibge END AS DECIMAL(5, 1)) AS pct_tea_ibge
FROM pivotado;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Tabelas de fatos: educação
-- MAGIC
-- MAGIC Mesmo padrão. Diferenças:
-- MAGIC - **Estudantes** (10146, 10148, 10149): denominador = total de estudantes do recorte.
-- MAGIC - **Taxa de escolarização** (10150, 10151): já vem como percentual, com 2 casas decimais. Aqui mostramos a **cláusula `PIVOT`**, alternativa ao `MAX(CASE WHEN ...)`.
-- MAGIC - **Nível de instrução** (10153): pessoas de 25 anos ou mais.
-- MAGIC - Colunas **`ordem_*`** permitem ordenar categorias de forma lógica (creche antes de doutorado), e não alfabética.

-- COMMAND ----------

-- 10146: estudantes (6+ anos), total e com TEA, por curso que frequentavam e grupo de idade
CREATE OR REPLACE TABLE espectro.silver.estudantes_tea_territorio_curso_idade AS
WITH base AS (
  SELECT
    espectro.silver.fn_nivel_territorial(NC) AS nivel_territorial,
    D1C                                      AS cod_territorio,
    D1N                                      AS nome_territorio,
    D4N                                      AS curso,
    D5N                                      AS grupo_idade,
    D2C                                      AS cod_variavel,
    espectro.silver.fn_valor_ibge(V)         AS valor
  FROM espectro.bronze.sidra_10146_brasil_regioes_ufs
),
pivotado AS (
  SELECT
    nivel_territorial, cod_territorio, nome_territorio, curso, grupo_idade,
    MAX(CASE WHEN cod_variavel = '12789' THEN valor END) AS estudantes,
    MAX(CASE WHEN cod_variavel = '13271' THEN valor END) AS estudantes_tea,
    MAX(CASE WHEN cod_variavel = '13409' THEN valor END) AS pct_estudantes_tea_ibge
  FROM base
  GROUP BY ALL
)
SELECT
  nivel_territorial, cod_territorio, nome_territorio,
  curso,
  CASE curso
    WHEN 'Total'                                                  THEN 0
    WHEN 'Creche'                                                 THEN 1
    WHEN 'Pré-escolar'                                            THEN 2
    WHEN 'Alfabetização de jovens e adultos'                      THEN 3
    WHEN 'Regular do ensino fundamental'                          THEN 4
    WHEN 'Educação de jovens e adultos do ensino fundamental'     THEN 5
    WHEN 'Regular do ensino médio'                                THEN 6
    WHEN 'Educação de jovens e adultos do ensino médio'           THEN 7
    WHEN 'Superior de graduação'                                  THEN 8
    WHEN 'Especialização de nível superior (mínimo de 360 horas)' THEN 9
    WHEN 'Mestrado'                                               THEN 10
    WHEN 'Doutorado'                                              THEN 11
  END                                           AS ordem_curso,
  grupo_idade,
  espectro.silver.fn_idade_inicial(grupo_idade) AS idade_inicial,
  CAST(estudantes     AS BIGINT)                AS estudantes,
  CAST(estudantes_tea AS BIGINT)                AS estudantes_tea,
  CAST(CASE WHEN estudantes = 0 THEN NULL ELSE pct_estudantes_tea_ibge END AS DECIMAL(5, 1)) AS pct_estudantes_tea_ibge
FROM pivotado;

-- COMMAND ----------

-- 10148: estudantes (6+ anos), total e com TEA, por sexo e grupo de idade
CREATE OR REPLACE TABLE espectro.silver.estudantes_tea_territorio_sexo_idade AS
WITH base AS (
  SELECT
    espectro.silver.fn_nivel_territorial(NC) AS nivel_territorial,
    D1C                                      AS cod_territorio,
    D1N                                      AS nome_territorio,
    D4N                                      AS sexo,
    D5N                                      AS grupo_idade,
    D2C                                      AS cod_variavel,
    espectro.silver.fn_valor_ibge(V)         AS valor
  FROM espectro.bronze.sidra_10148_brasil_regioes_ufs
),
pivotado AS (
  SELECT
    nivel_territorial, cod_territorio, nome_territorio, sexo, grupo_idade,
    MAX(CASE WHEN cod_variavel = '12789' THEN valor END) AS estudantes,
    MAX(CASE WHEN cod_variavel = '13271' THEN valor END) AS estudantes_tea,
    MAX(CASE WHEN cod_variavel = '13409' THEN valor END) AS pct_estudantes_tea_ibge
  FROM base
  GROUP BY ALL
)
SELECT
  nivel_territorial, cod_territorio, nome_territorio, sexo, grupo_idade,
  espectro.silver.fn_idade_inicial(grupo_idade) AS idade_inicial,
  CAST(estudantes     AS BIGINT)                AS estudantes,
  CAST(estudantes_tea AS BIGINT)                AS estudantes_tea,
  CAST(CASE WHEN estudantes = 0 THEN NULL ELSE pct_estudantes_tea_ibge END AS DECIMAL(5, 1)) AS pct_estudantes_tea_ibge
FROM pivotado;

-- COMMAND ----------

-- 10149: estudantes (6+ anos), total e com TEA, por cor ou raça e grupo de idade
CREATE OR REPLACE TABLE espectro.silver.estudantes_tea_territorio_cor_raca_idade AS
WITH base AS (
  SELECT
    espectro.silver.fn_nivel_territorial(NC) AS nivel_territorial,
    D1C                                      AS cod_territorio,
    D1N                                      AS nome_territorio,
    D4N                                      AS cor_raca,
    D5N                                      AS grupo_idade,
    D2C                                      AS cod_variavel,
    espectro.silver.fn_valor_ibge(V)         AS valor
  FROM espectro.bronze.sidra_10149_brasil_regioes_ufs
),
pivotado AS (
  SELECT
    nivel_territorial, cod_territorio, nome_territorio, cor_raca, grupo_idade,
    MAX(CASE WHEN cod_variavel = '12789' THEN valor END) AS estudantes,
    MAX(CASE WHEN cod_variavel = '13271' THEN valor END) AS estudantes_tea,
    MAX(CASE WHEN cod_variavel = '13409' THEN valor END) AS pct_estudantes_tea_ibge
  FROM base
  GROUP BY ALL
)
SELECT
  nivel_territorial, cod_territorio, nome_territorio, cor_raca, grupo_idade,
  espectro.silver.fn_idade_inicial(grupo_idade) AS idade_inicial,
  CAST(estudantes     AS BIGINT)                AS estudantes,
  CAST(estudantes_tea AS BIGINT)                AS estudantes_tea,
  CAST(CASE WHEN estudantes = 0 THEN NULL ELSE pct_estudantes_tea_ibge END AS DECIMAL(5, 1)) AS pct_estudantes_tea_ibge
FROM pivotado;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### A cláusula `PIVOT`
-- MAGIC ```sql
-- MAGIC SELECT * FROM (<consulta com colunas de agrupamento, coluna-pivô e valor>)
-- MAGIC PIVOT ( <agregação>(valor) FOR coluna_pivo IN ('valor1' AS nome1, 'valor2' AS nome2) )
-- MAGIC ```
-- MAGIC Todas as colunas da subconsulta que não são o valor nem a coluna-pivô viram o agrupamento implícito. O resultado é o mesmo do `MAX(CASE WHEN ...)` + `GROUP BY`, com sintaxe mais curta. Em compensação, é menos flexível (ex.: não dá para aplicar regras diferentes por coluna dentro do pivot).
-- MAGIC
-- MAGIC **Limitação documentada:** as tabelas de taxa não trazem o denominador (população do grupo). Então não dá para separar "taxa 0%" de "grupo sem ninguém". O `-` vira 0, conforme a convenção do IBGE. Afeta só recortes muito pequenos (ex.: pessoas amarelas com TEA de 25+ anos em Roraima).

-- COMMAND ----------

-- 10150: taxa de escolarização (6+ anos), geral e com TEA, por sexo e grupo de idade — usando PIVOT
CREATE OR REPLACE TABLE espectro.silver.escolarizacao_tea_territorio_sexo_idade AS
WITH pivotado AS (
  SELECT *
  FROM (
    SELECT
      espectro.silver.fn_nivel_territorial(NC) AS nivel_territorial,
      D1C                                      AS cod_territorio,
      D1N                                      AS nome_territorio,
      D4N                                      AS sexo,
      D5N                                      AS grupo_idade,
      D2C                                      AS cod_variavel,
      espectro.silver.fn_valor_ibge(V)         AS valor
    FROM espectro.bronze.sidra_10150_brasil_regioes_ufs
  )
  PIVOT (
    MAX(valor) FOR cod_variavel IN (
      '12805' AS taxa_escolarizacao_geral,
      '13275' AS taxa_escolarizacao_tea
    )
  )
)
SELECT
  nivel_territorial, cod_territorio, nome_territorio, sexo, grupo_idade,
  espectro.silver.fn_idade_inicial(grupo_idade)           AS idade_inicial,
  CAST(taxa_escolarizacao_geral AS DECIMAL(5, 2))         AS taxa_escolarizacao_geral,
  CAST(taxa_escolarizacao_tea   AS DECIMAL(5, 2))         AS taxa_escolarizacao_tea
FROM pivotado;

-- COMMAND ----------

-- 10151: taxa de escolarização (6+ anos), geral e com TEA, por cor ou raça e grupo de idade — usando PIVOT
CREATE OR REPLACE TABLE espectro.silver.escolarizacao_tea_territorio_cor_raca_idade AS
WITH pivotado AS (
  SELECT *
  FROM (
    SELECT
      espectro.silver.fn_nivel_territorial(NC) AS nivel_territorial,
      D1C                                      AS cod_territorio,
      D1N                                      AS nome_territorio,
      D4N                                      AS cor_raca,
      D5N                                      AS grupo_idade,
      D2C                                      AS cod_variavel,
      espectro.silver.fn_valor_ibge(V)         AS valor
    FROM espectro.bronze.sidra_10151_brasil_regioes_ufs
  )
  PIVOT (
    MAX(valor) FOR cod_variavel IN (
      '12805' AS taxa_escolarizacao_geral,
      '13275' AS taxa_escolarizacao_tea
    )
  )
)
SELECT
  nivel_territorial, cod_territorio, nome_territorio, cor_raca, grupo_idade,
  espectro.silver.fn_idade_inicial(grupo_idade)           AS idade_inicial,
  CAST(taxa_escolarizacao_geral AS DECIMAL(5, 2))         AS taxa_escolarizacao_geral,
  CAST(taxa_escolarizacao_tea   AS DECIMAL(5, 2))         AS taxa_escolarizacao_tea
FROM pivotado;

-- COMMAND ----------

-- 10153: pessoas de 25+ anos, total e com TEA, por sexo e nível de instrução
CREATE OR REPLACE TABLE espectro.silver.instrucao_tea_territorio_sexo AS
WITH base AS (
  SELECT
    espectro.silver.fn_nivel_territorial(NC) AS nivel_territorial,
    D1C                                      AS cod_territorio,
    D1N                                      AS nome_territorio,
    D4N                                      AS sexo,
    D5N                                      AS nivel_instrucao,
    D2C                                      AS cod_variavel,
    espectro.silver.fn_valor_ibge(V)         AS valor
  FROM espectro.bronze.sidra_10153_brasil_regioes_ufs
),
pivotado AS (
  SELECT
    nivel_territorial, cod_territorio, nome_territorio, sexo, nivel_instrucao,
    MAX(CASE WHEN cod_variavel = '1643'  THEN valor END) AS pessoas_25_mais,
    MAX(CASE WHEN cod_variavel = '13310' THEN valor END) AS pessoas_25_mais_tea,
    MAX(CASE WHEN cod_variavel = '13410' THEN valor END) AS pct_tea_ibge
  FROM base
  GROUP BY ALL
)
SELECT
  nivel_territorial, cod_territorio, nome_territorio, sexo,
  nivel_instrucao,
  CASE nivel_instrucao
    WHEN 'Total'                                   THEN 0
    WHEN 'Sem instrução e fundamental incompleto'  THEN 1
    WHEN 'Fundamental completo e médio incompleto' THEN 2
    WHEN 'Médio completo e superior incompleto'    THEN 3
    WHEN 'Superior completo'                       THEN 4
  END                                           AS ordem_instrucao,
  CAST(pessoas_25_mais     AS BIGINT)           AS pessoas_25_mais,
  CAST(pessoas_25_mais_tea AS BIGINT)           AS pessoas_25_mais_tea,
  CAST(CASE WHEN pessoas_25_mais = 0 THEN NULL ELSE pct_tea_ibge END AS DECIMAL(5, 1)) AS pct_tea_ibge
FROM pivotado;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Documentação com `COMMENT ON`
-- MAGIC
-- MAGIC Comentários aparecem no **Catalog Explorer**, no `DESCRIBE TABLE` e no `information_schema`. Além disso, são lidos pelo **Genie** e pelo **assistente de IA** para entender o que cada coluna significa. Bons comentários = respostas melhores em linguagem natural (Etapa 8).
-- MAGIC
-- MAGIC Duas sintaxes equivalentes para coluna:
-- MAGIC ```sql
-- MAGIC COMMENT ON COLUMN catalogo.schema.tabela.coluna IS 'texto';
-- MAGIC ALTER TABLE catalogo.schema.tabela ALTER COLUMN coluna COMMENT 'texto';
-- MAGIC ```
-- MAGIC E para tabela: `COMMENT ON TABLE catalogo.schema.tabela IS 'texto';`

-- COMMAND ----------

-- dim_municipio
COMMENT ON TABLE espectro.silver.dim_municipio IS 'Dimensão de municípios brasileiros (API de Localidades do IBGE). 5.571 municípios: inclui Boa Esperança do Norte (MT), instalado após o Censo 2022 e portanto sem dados censitários. Chave: cod_municipio.';
COMMENT ON COLUMN espectro.silver.dim_municipio.cod_municipio             IS 'Código IBGE do município, 7 dígitos (texto). Chave primária.';
COMMENT ON COLUMN espectro.silver.dim_municipio.cod_municipio_6           IS 'Código IBGE do município sem o dígito verificador (6 dígitos), usado em bases como o DATASUS.';
COMMENT ON COLUMN espectro.silver.dim_municipio.nome_municipio            IS 'Nome oficial do município.';
COMMENT ON COLUMN espectro.silver.dim_municipio.cod_uf                    IS 'Código IBGE da Unidade da Federação (2 dígitos, texto). Igual aos 2 primeiros dígitos de cod_municipio.';
COMMENT ON COLUMN espectro.silver.dim_municipio.sigla_uf                  IS 'Sigla da UF (ex.: MG, SP).';
COMMENT ON COLUMN espectro.silver.dim_municipio.nome_uf                   IS 'Nome da UF.';
COMMENT ON COLUMN espectro.silver.dim_municipio.cod_regiao                IS 'Código da Grande Região: 1 Norte, 2 Nordeste, 3 Sudeste, 4 Sul, 5 Centro-Oeste.';
COMMENT ON COLUMN espectro.silver.dim_municipio.sigla_regiao              IS 'Sigla da Grande Região (N, NE, SE, S, CO).';
COMMENT ON COLUMN espectro.silver.dim_municipio.nome_regiao               IS 'Nome da Grande Região.';
COMMENT ON COLUMN espectro.silver.dim_municipio.cod_regiao_intermediaria  IS 'Código da Região Geográfica Intermediária (divisão regional do IBGE de 2017).';
COMMENT ON COLUMN espectro.silver.dim_municipio.nome_regiao_intermediaria IS 'Nome da Região Geográfica Intermediária.';
COMMENT ON COLUMN espectro.silver.dim_municipio.cod_regiao_imediata       IS 'Código da Região Geográfica Imediata (divisão regional do IBGE de 2017).';
COMMENT ON COLUMN espectro.silver.dim_municipio.nome_regiao_imediata      IS 'Nome da Região Geográfica Imediata.';

-- COMMAND ----------

-- dim_uf
COMMENT ON TABLE espectro.silver.dim_uf IS 'Dimensão das 27 Unidades da Federação com sua Grande Região. Chave: cod_uf.';
COMMENT ON COLUMN espectro.silver.dim_uf.cod_uf       IS 'Código IBGE da UF (2 dígitos, texto). Chave primária.';
COMMENT ON COLUMN espectro.silver.dim_uf.sigla_uf     IS 'Sigla da UF (ex.: MG, SP).';
COMMENT ON COLUMN espectro.silver.dim_uf.nome_uf      IS 'Nome da UF.';
COMMENT ON COLUMN espectro.silver.dim_uf.cod_regiao   IS 'Código da Grande Região: 1 Norte, 2 Nordeste, 3 Sudeste, 4 Sul, 5 Centro-Oeste.';
COMMENT ON COLUMN espectro.silver.dim_uf.sigla_regiao IS 'Sigla da Grande Região (N, NE, SE, S, CO).';
COMMENT ON COLUMN espectro.silver.dim_uf.nome_regiao  IS 'Nome da Grande Região.';

-- COMMAND ----------

-- pop_tea_municipio_sexo
COMMENT ON TABLE espectro.silver.pop_tea_municipio_sexo IS 'Censo 2022 (SIDRA 10145): população residente total e diagnosticada com TEA (autismo) por município e sexo. Inclui a categoria sexo = Total. 1 linha por município x sexo. Resultados preliminares da amostra.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_sexo.cod_municipio       IS 'Código IBGE do município, 7 dígitos. Liga com silver.dim_municipio.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_sexo.cod_uf              IS 'Código IBGE da UF (2 primeiros dígitos do município). Liga com silver.dim_uf.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_sexo.sexo                IS 'Sexo: Total, Homens ou Mulheres. Para não contar em dobro, filtre Total OU some Homens + Mulheres.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_sexo.populacao_residente IS 'População residente (pessoas). Dado do universo do Censo.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_sexo.populacao_tea       IS 'População residente diagnosticada com autismo (pessoas). Estimativa da amostra, autodeclarada.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_sexo.pct_tea_ibge        IS 'Percentual da população diagnosticada com autismo, como publicado pelo IBGE (1 casa decimal). NULL quando a população é zero.';

-- COMMAND ----------

-- pop_tea_territorio_sexo_idade
COMMENT ON TABLE espectro.silver.pop_tea_territorio_sexo_idade IS 'Censo 2022 (SIDRA 10145): população residente total e diagnosticada com TEA por sexo e grupo de idade quinquenal, para Brasil, Grandes Regiões e UFs. Inclui categorias Total. Base da pirâmide etária.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_sexo_idade.nivel_territorial   IS 'Nível territorial: Brasil, Grande Região ou UF. Sempre filtre por ele: o código 1 é Brasil E região Norte.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_sexo_idade.cod_territorio      IS 'Código do território: 1 = Brasil; 1 a 5 = Grande Região; 11 a 53 = UF (liga com silver.dim_uf.cod_uf).';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_sexo_idade.nome_territorio     IS 'Nome do território (Brasil, nome da região ou da UF).';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_sexo_idade.sexo                IS 'Sexo: Total, Homens ou Mulheres.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_sexo_idade.grupo_idade         IS 'Grupo de idade quinquenal (0 a 4 anos ... 100 anos ou mais) ou Total.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_sexo_idade.idade_inicial       IS 'Idade inicial do grupo (0, 5, 10 ... 100). NULL para Total. Use para ordenar as faixas.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_sexo_idade.populacao_residente IS 'População residente (pessoas).';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_sexo_idade.populacao_tea       IS 'População residente diagnosticada com autismo (pessoas). Estimativa da amostra.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_sexo_idade.pct_tea_ibge        IS 'Percentual diagnosticado com autismo, como publicado pelo IBGE. NULL quando a população é zero.';

-- COMMAND ----------

-- pop_tea_municipio_cor_raca
COMMENT ON TABLE espectro.silver.pop_tea_municipio_cor_raca IS 'Censo 2022 (SIDRA 10147): população residente total e diagnosticada com TEA por município e cor ou raça. Deduplicada (a API devolveu 1.134 linhas repetidas). A soma das 5 categorias é um pouco menor que o Total.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_cor_raca.cod_municipio       IS 'Código IBGE do município, 7 dígitos. Liga com silver.dim_municipio.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_cor_raca.cod_uf              IS 'Código IBGE da UF. Liga com silver.dim_uf.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_cor_raca.cor_raca            IS 'Cor ou raça: Total, Branca, Preta, Amarela, Parda ou Indígena.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_cor_raca.populacao_residente IS 'População residente (pessoas).';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_cor_raca.populacao_tea       IS 'População residente diagnosticada com autismo (pessoas). Estimativa da amostra.';
COMMENT ON COLUMN espectro.silver.pop_tea_municipio_cor_raca.pct_tea_ibge        IS 'Percentual diagnosticado com autismo, como publicado pelo IBGE. NULL quando a população do grupo é zero.';

-- COMMAND ----------

-- pop_tea_territorio_cor_raca
COMMENT ON TABLE espectro.silver.pop_tea_territorio_cor_raca IS 'Censo 2022 (SIDRA 10147): população residente total e diagnosticada com TEA por cor ou raça, para Brasil, Grandes Regiões e UFs.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_cor_raca.nivel_territorial   IS 'Nível territorial: Brasil, Grande Região ou UF. Sempre filtre por ele.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_cor_raca.cod_territorio      IS 'Código do território: 1 = Brasil; 1 a 5 = Grande Região; 11 a 53 = UF.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_cor_raca.nome_territorio     IS 'Nome do território.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_cor_raca.cor_raca            IS 'Cor ou raça: Total, Branca, Preta, Amarela, Parda ou Indígena.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_cor_raca.populacao_residente IS 'População residente (pessoas).';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_cor_raca.populacao_tea       IS 'População residente diagnosticada com autismo (pessoas). Estimativa da amostra.';
COMMENT ON COLUMN espectro.silver.pop_tea_territorio_cor_raca.pct_tea_ibge        IS 'Percentual diagnosticado com autismo, como publicado pelo IBGE.';

-- COMMAND ----------

-- estudantes_tea_territorio_curso_idade
COMMENT ON TABLE espectro.silver.estudantes_tea_territorio_curso_idade IS 'Censo 2022 (SIDRA 10146): estudantes de 6 anos ou mais, total e diagnosticados com TEA, por curso que frequentavam e grupo de idade, para Brasil, Grandes Regiões e UFs.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_curso_idade.nivel_territorial       IS 'Nível territorial: Brasil, Grande Região ou UF.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_curso_idade.cod_territorio          IS 'Código do território: 1 = Brasil; 1 a 5 = Grande Região; 11 a 53 = UF.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_curso_idade.nome_territorio         IS 'Nome do território.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_curso_idade.curso                   IS 'Curso que frequentavam (creche ... doutorado) ou Total.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_curso_idade.ordem_curso             IS 'Ordem lógica do curso (0 = Total, 1 = Creche ... 11 = Doutorado). Use para ordenar.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_curso_idade.grupo_idade             IS 'Grupo de idade do estudante: 6 a 14, 15 a 17, 18 a 24, 25 anos ou mais, ou Total.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_curso_idade.idade_inicial           IS 'Idade inicial do grupo. NULL para Total.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_curso_idade.estudantes              IS 'Estudantes de 6 anos ou mais (pessoas).';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_curso_idade.estudantes_tea          IS 'Estudantes de 6 anos ou mais diagnosticados com autismo (pessoas).';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_curso_idade.pct_estudantes_tea_ibge IS 'Percentual de estudantes com autismo no total de estudantes, como publicado pelo IBGE. NULL quando não há estudantes.';

-- COMMAND ----------

-- estudantes_tea_territorio_sexo_idade
COMMENT ON TABLE espectro.silver.estudantes_tea_territorio_sexo_idade IS 'Censo 2022 (SIDRA 10148): estudantes de 6 anos ou mais, total e diagnosticados com TEA, por sexo e grupo de idade, para Brasil, Grandes Regiões e UFs.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_sexo_idade.nivel_territorial       IS 'Nível territorial: Brasil, Grande Região ou UF.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_sexo_idade.cod_territorio          IS 'Código do território: 1 = Brasil; 1 a 5 = Grande Região; 11 a 53 = UF.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_sexo_idade.nome_territorio         IS 'Nome do território.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_sexo_idade.sexo                    IS 'Sexo: Total, Homens ou Mulheres.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_sexo_idade.grupo_idade             IS 'Grupo de idade do estudante: 6 a 14, 15 a 17, 18 a 24, 25 anos ou mais, ou Total.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_sexo_idade.idade_inicial           IS 'Idade inicial do grupo. NULL para Total.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_sexo_idade.estudantes              IS 'Estudantes de 6 anos ou mais (pessoas).';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_sexo_idade.estudantes_tea          IS 'Estudantes de 6 anos ou mais diagnosticados com autismo (pessoas).';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_sexo_idade.pct_estudantes_tea_ibge IS 'Percentual de estudantes com autismo no total de estudantes, como publicado pelo IBGE.';

-- COMMAND ----------

-- estudantes_tea_territorio_cor_raca_idade
COMMENT ON TABLE espectro.silver.estudantes_tea_territorio_cor_raca_idade IS 'Censo 2022 (SIDRA 10149): estudantes de 6 anos ou mais, total e diagnosticados com TEA, por cor ou raça e grupo de idade, para Brasil, Grandes Regiões e UFs.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_cor_raca_idade.nivel_territorial       IS 'Nível territorial: Brasil, Grande Região ou UF.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_cor_raca_idade.cod_territorio          IS 'Código do território: 1 = Brasil; 1 a 5 = Grande Região; 11 a 53 = UF.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_cor_raca_idade.nome_territorio         IS 'Nome do território.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_cor_raca_idade.cor_raca                IS 'Cor ou raça: Total, Branca, Preta, Amarela, Parda ou Indígena.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_cor_raca_idade.grupo_idade             IS 'Grupo de idade do estudante: 6 a 14, 15 a 17, 18 a 24, 25 anos ou mais, ou Total.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_cor_raca_idade.idade_inicial           IS 'Idade inicial do grupo. NULL para Total.';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_cor_raca_idade.estudantes              IS 'Estudantes de 6 anos ou mais (pessoas).';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_cor_raca_idade.estudantes_tea          IS 'Estudantes de 6 anos ou mais diagnosticados com autismo (pessoas).';
COMMENT ON COLUMN espectro.silver.estudantes_tea_territorio_cor_raca_idade.pct_estudantes_tea_ibge IS 'Percentual de estudantes com autismo no total de estudantes, como publicado pelo IBGE. NULL quando não há estudantes.';

-- COMMAND ----------

-- escolarizacao_tea_territorio_sexo_idade
COMMENT ON TABLE espectro.silver.escolarizacao_tea_territorio_sexo_idade IS 'Censo 2022 (SIDRA 10150): taxa de escolarização (% das pessoas de 6 anos ou mais que frequentam escola) na população geral e na população com TEA, por sexo e grupo de idade, para Brasil, Grandes Regiões e UFs.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_sexo_idade.nivel_territorial        IS 'Nível territorial: Brasil, Grande Região ou UF.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_sexo_idade.cod_territorio           IS 'Código do território: 1 = Brasil; 1 a 5 = Grande Região; 11 a 53 = UF.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_sexo_idade.nome_territorio          IS 'Nome do território.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_sexo_idade.sexo                     IS 'Sexo: Total, Homens ou Mulheres.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_sexo_idade.grupo_idade              IS 'Grupo de idade: 6 a 14, 15 a 17, 18 a 24, 25 anos ou mais, ou Total.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_sexo_idade.idade_inicial            IS 'Idade inicial do grupo. NULL para Total.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_sexo_idade.taxa_escolarizacao_geral IS 'Taxa de escolarização da população geral do recorte (%, 2 casas decimais).';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_sexo_idade.taxa_escolarizacao_tea   IS 'Taxa de escolarização da população diagnosticada com autismo do recorte (%, 2 casas decimais).';

-- COMMAND ----------

-- escolarizacao_tea_territorio_cor_raca_idade
COMMENT ON TABLE espectro.silver.escolarizacao_tea_territorio_cor_raca_idade IS 'Censo 2022 (SIDRA 10151): taxa de escolarização na população geral e na população com TEA, por cor ou raça e grupo de idade, para Brasil, Grandes Regiões e UFs. O símbolo "-" foi tratado como 0 (sem denominador para distinguir de grupo vazio).';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_cor_raca_idade.nivel_territorial        IS 'Nível territorial: Brasil, Grande Região ou UF.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_cor_raca_idade.cod_territorio           IS 'Código do território: 1 = Brasil; 1 a 5 = Grande Região; 11 a 53 = UF.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_cor_raca_idade.nome_territorio          IS 'Nome do território.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_cor_raca_idade.cor_raca                 IS 'Cor ou raça: Total, Branca, Preta, Amarela, Parda ou Indígena.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_cor_raca_idade.grupo_idade              IS 'Grupo de idade: 6 a 14, 15 a 17, 18 a 24, 25 anos ou mais, ou Total.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_cor_raca_idade.idade_inicial            IS 'Idade inicial do grupo. NULL para Total.';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_cor_raca_idade.taxa_escolarizacao_geral IS 'Taxa de escolarização da população geral do recorte (%).';
COMMENT ON COLUMN espectro.silver.escolarizacao_tea_territorio_cor_raca_idade.taxa_escolarizacao_tea   IS 'Taxa de escolarização da população diagnosticada com autismo do recorte (%).';

-- COMMAND ----------

-- instrucao_tea_territorio_sexo
COMMENT ON TABLE espectro.silver.instrucao_tea_territorio_sexo IS 'Censo 2022 (SIDRA 10153): pessoas de 25 anos ou mais, total e diagnosticadas com TEA, por sexo e nível de instrução, para Brasil, Grandes Regiões e UFs.';
COMMENT ON COLUMN espectro.silver.instrucao_tea_territorio_sexo.nivel_territorial   IS 'Nível territorial: Brasil, Grande Região ou UF.';
COMMENT ON COLUMN espectro.silver.instrucao_tea_territorio_sexo.cod_territorio      IS 'Código do território: 1 = Brasil; 1 a 5 = Grande Região; 11 a 53 = UF.';
COMMENT ON COLUMN espectro.silver.instrucao_tea_territorio_sexo.nome_territorio     IS 'Nome do território.';
COMMENT ON COLUMN espectro.silver.instrucao_tea_territorio_sexo.sexo                IS 'Sexo: Total, Homens ou Mulheres.';
COMMENT ON COLUMN espectro.silver.instrucao_tea_territorio_sexo.nivel_instrucao     IS 'Nível de instrução mais alto concluído, ou Total.';
COMMENT ON COLUMN espectro.silver.instrucao_tea_territorio_sexo.ordem_instrucao     IS 'Ordem lógica do nível (0 = Total, 1 = Sem instrução ... 4 = Superior completo).';
COMMENT ON COLUMN espectro.silver.instrucao_tea_territorio_sexo.pessoas_25_mais     IS 'Pessoas de 25 anos ou mais (pessoas).';
COMMENT ON COLUMN espectro.silver.instrucao_tea_territorio_sexo.pessoas_25_mais_tea IS 'Pessoas de 25 anos ou mais diagnosticadas com autismo (pessoas).';
COMMENT ON COLUMN espectro.silver.instrucao_tea_territorio_sexo.pct_tea_ibge        IS 'Percentual de pessoas com autismo no total de pessoas de 25+ anos do recorte, como publicado pelo IBGE.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 7. Validação (testes de qualidade de dados)
-- MAGIC
-- MAGIC Cada consulta abaixo responde uma pergunta "isso está certo?". Todas devem retornar **OK** (ou o número indicado no comentário).

-- COMMAND ----------

-- 7.1 Contagem de linhas esperada (territórios x categorias)
SELECT tabela, linhas, esperado, IF(linhas = esperado, 'OK', 'ERRO') AS status FROM (
            SELECT 'dim_municipio' AS tabela, COUNT(*) AS linhas, 5571 AS esperado FROM espectro.silver.dim_municipio
  UNION ALL SELECT 'dim_uf',                                  COUNT(*),    27 FROM espectro.silver.dim_uf
  UNION ALL SELECT 'pop_tea_municipio_sexo',                  COUNT(*), 16710 FROM espectro.silver.pop_tea_municipio_sexo                  -- 5570 x 3 sexos
  UNION ALL SELECT 'pop_tea_territorio_sexo_idade',           COUNT(*),  2178 FROM espectro.silver.pop_tea_territorio_sexo_idade           -- 33 x 3 x 22
  UNION ALL SELECT 'pop_tea_municipio_cor_raca',              COUNT(*), 33420 FROM espectro.silver.pop_tea_municipio_cor_raca              -- 5570 x 6 (sem duplicatas!)
  UNION ALL SELECT 'pop_tea_territorio_cor_raca',             COUNT(*),   198 FROM espectro.silver.pop_tea_territorio_cor_raca             -- 33 x 6
  UNION ALL SELECT 'estudantes_tea_territorio_curso_idade',   COUNT(*),  1980 FROM espectro.silver.estudantes_tea_territorio_curso_idade   -- 33 x 12 x 5
  UNION ALL SELECT 'estudantes_tea_territorio_sexo_idade',    COUNT(*),   495 FROM espectro.silver.estudantes_tea_territorio_sexo_idade    -- 33 x 3 x 5
  UNION ALL SELECT 'estudantes_tea_territorio_cor_raca_idade',COUNT(*),   990 FROM espectro.silver.estudantes_tea_territorio_cor_raca_idade-- 33 x 6 x 5
  UNION ALL SELECT 'escolarizacao_tea_territorio_sexo_idade', COUNT(*),   495 FROM espectro.silver.escolarizacao_tea_territorio_sexo_idade
  UNION ALL SELECT 'escolarizacao_tea_territorio_cor_raca_idade', COUNT(*), 990 FROM espectro.silver.escolarizacao_tea_territorio_cor_raca_idade
  UNION ALL SELECT 'instrucao_tea_territorio_sexo',           COUNT(*),   495 FROM espectro.silver.instrucao_tea_territorio_sexo           -- 33 x 3 x 5
)
ORDER BY tabela;

-- COMMAND ----------

-- 7.2 Unicidade das chaves (a PK é informativa: quem garante somos nós)
SELECT 'dim_municipio' AS tabela,
       IF(COUNT(*) = COUNT(DISTINCT cod_municipio), 'OK', 'ERRO') AS status
FROM espectro.silver.dim_municipio
UNION ALL
SELECT 'pop_tea_municipio_cor_raca',
       IF(COUNT(*) = COUNT(DISTINCT cod_municipio, cor_raca), 'OK', 'ERRO')
FROM espectro.silver.pop_tea_municipio_cor_raca
UNION ALL
SELECT 'pop_tea_territorio_sexo_idade',
       IF(COUNT(*) = COUNT(DISTINCT nivel_territorial, cod_territorio, sexo, grupo_idade), 'OK', 'ERRO')
FROM espectro.silver.pop_tea_territorio_sexo_idade;

-- COMMAND ----------

-- 7.3 Nenhum NULL inesperado em contagens de pessoas
SELECT
  IF(count_if(populacao_residente IS NULL) = 0, 'OK', 'ERRO') AS populacao_sem_nulos,
  IF(count_if(populacao_tea       IS NULL) = 0, 'OK', 'ERRO') AS tea_sem_nulos,
  count_if(pct_tea_ibge IS NULL)                              AS pct_nulos_por_denominador_zero  -- esperado: 3543
FROM espectro.silver.pop_tea_municipio_cor_raca;

-- COMMAND ----------

-- 7.4 Consistência entre arquivos: soma dos municípios vs. total do Brasil
-- População (universo) deve bater exatamente; TEA (amostra) pode diferir por arredondamento.
WITH municipios AS (
  SELECT SUM(populacao_residente) AS pop, SUM(populacao_tea) AS tea
  FROM espectro.silver.pop_tea_municipio_sexo
  WHERE sexo = 'Total'
),
brasil AS (
  SELECT populacao_residente AS pop, populacao_tea AS tea
  FROM espectro.silver.pop_tea_territorio_sexo_idade
  WHERE nivel_territorial = 'Brasil' AND sexo = 'Total' AND grupo_idade = 'Total'
)
SELECT
  m.pop AS pop_soma_municipios, b.pop AS pop_brasil,
  IF(m.pop = b.pop, 'OK', 'ERRO')                AS status_pop,
  m.tea AS tea_soma_municipios, b.tea AS tea_brasil,
  IF(abs(m.tea - b.tea) <= 5, 'OK', 'ERRO')      AS status_tea   -- tolerância para arredondamento da amostra
FROM municipios m CROSS JOIN brasil b;

-- COMMAND ----------

-- 7.5 Todo município do Censo existe na dimensão? (esperado: 0 órfãos)
-- E o contrário: quais municípios da dimensão não estão no Censo? (esperado: Boa Esperança do Norte/MT)
SELECT 'censo sem dimensao' AS caso, f.cod_municipio, NULL AS nome_municipio
FROM espectro.silver.pop_tea_municipio_sexo f
LEFT ANTI JOIN espectro.silver.dim_municipio d ON f.cod_municipio = d.cod_municipio
UNION ALL
SELECT 'dimensao sem censo', d.cod_municipio, d.nome_municipio || ' (' || d.sigla_uf || ')'
FROM espectro.silver.dim_municipio d
LEFT ANTI JOIN (SELECT DISTINCT cod_municipio FROM espectro.silver.pop_tea_municipio_sexo) f
  ON f.cod_municipio = d.cod_municipio;

-- `LEFT ANTI JOIN` devolve as linhas da esquerda que NÃO têm par na direita.
-- É o jeito mais direto de achar "órfãos" (equivale a NOT EXISTS).

-- COMMAND ----------

-- 7.6 Percentual do IBGE vs. recalculado: quantos divergem e em quanto?
-- Esperado: diferenças de no máximo 0,1 ponto (o IBGE calcula a partir das estimativas não arredondadas).
SELECT
  round(round(populacao_tea / populacao_residente * 100, 1) - pct_tea_ibge, 1) AS diferenca_pp,
  COUNT(*) AS recortes
FROM espectro.silver.pop_tea_municipio_sexo
WHERE populacao_residente > 0
GROUP BY ALL
ORDER BY diferenca_pp;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 8. Explorando o resultado

-- COMMAND ----------

SHOW TABLES IN espectro.silver;

-- COMMAND ----------

-- Funções (UDFs) do schema, via information_schema (o "catálogo de metadados" em SQL).
-- Obs.: SHOW USER FUNCTIONS não aceita nome com catálogo (espectro.silver); exigiria USE CATALOG antes.
SELECT routine_name, data_type AS tipo_retorno, comment
FROM espectro.information_schema.routines
WHERE routine_schema = 'silver'
ORDER BY routine_name;

-- COMMAND ----------

-- Comentários e constraints aparecem aqui (role até o fim do resultado)
DESCRIBE TABLE EXTENDED espectro.silver.dim_municipio;

-- COMMAND ----------

-- Uma espiada: população e TEA em Belo Horizonte, por sexo
SELECT d.nome_municipio, d.sigla_uf, f.sexo, f.populacao_residente, f.populacao_tea, f.pct_tea_ibge
FROM espectro.silver.pop_tea_municipio_sexo f
JOIN espectro.silver.dim_municipio d USING (cod_municipio)
WHERE d.nome_municipio = 'Belo Horizonte';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## ✅ Fim da Silver
-- MAGIC - 3 SQL UDFs, 2 dimensões com PK e 10 tabelas de fatos tipadas, deduplicadas e documentadas.
-- MAGIC - Próximo notebook: **03_gold.sql** (prevalência, rankings com window functions, pirâmide etária, escolarização).

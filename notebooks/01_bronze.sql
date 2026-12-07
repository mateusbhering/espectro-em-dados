-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 01 · Bronze — ingestão dos dados crus
-- MAGIC
-- MAGIC **Projeto:** Espectro em Dados — prevalência de TEA no Brasil (Censo 2022 / IBGE)
-- MAGIC
-- MAGIC Neste notebook vamos:
-- MAGIC 1. Criar o **catálogo** `espectro` e os **schemas** `bronze`, `silver` e `gold` (Unity Catalog).
-- MAGIC 2. Criar um **Volume** para guardar os CSVs baixados na Etapa 1.
-- MAGIC 3. Carregar os CSVs em **tabelas Delta bronze**, sem tratamento, de duas formas:
-- MAGIC    `read_files` (com CTAS) e `COPY INTO`.
-- MAGIC 4. Validar a carga (contagem de linhas, colunas de auditoria).
-- MAGIC
-- MAGIC ### Como executar
-- MAGIC - Anexe o notebook a **Serverless** ou a um **SQL Warehouse** (ambos funcionam: o notebook só tem SQL).
-- MAGIC - Rode célula por célula na primeira vez, para entender cada passo. Há uma **pausa manual** (upload dos arquivos) depois da célula do Volume.
-- MAGIC
-- MAGIC ### O modelo de 3 níveis do Unity Catalog
-- MAGIC ```
-- MAGIC catálogo  .  schema  .  objeto (tabela, view, volume, função)
-- MAGIC espectro  .  bronze  .  sidra_10145_municipios
-- MAGIC ```
-- MAGIC Todo objeto é referenciado por esse nome de três partes. É também nesses níveis que as permissões (GRANT) são herdadas: o que vale para o catálogo vale para tudo dentro dele.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Catálogo e schemas
-- MAGIC
-- MAGIC - `IF NOT EXISTS` torna o comando **idempotente**: rodar de novo não dá erro nem apaga nada.
-- MAGIC - Sem `MANAGED LOCATION`, o catálogo usa o armazenamento padrão do metastore. Tudo o que criarmos será **gerenciado** (managed): o Databricks cuida dos arquivos, e um `DROP TABLE` apaga também os dados.
-- MAGIC - Cada camada do medalhão vira um schema. Assim fica fácil dar permissões diferentes por camada (ex.: analistas só leem `gold`).
-- MAGIC
-- MAGIC > **Se a Free Edition recusar `CREATE CATALOG`:** use o catálogo `workspace`, que já existe. Troque `espectro` por `workspace` neste e nos próximos notebooks (Localizar e substituir: `espectro.` → `workspace.`).

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS espectro
  COMMENT 'Espectro em Dados: TEA no Censo Demográfico 2022 (IBGE). Projeto de portfólio.';

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS espectro.bronze
  COMMENT 'Camada Bronze: dados crus do IBGE, como vieram da fonte (tudo STRING).';

CREATE SCHEMA IF NOT EXISTS espectro.silver
  COMMENT 'Camada Silver: dados limpos, tipados, deduplicados e documentados.';

CREATE SCHEMA IF NOT EXISTS espectro.gold
  COMMENT 'Camada Gold: tabelas analíticas prontas para dashboard e Genie.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Volume para os arquivos crus
-- MAGIC
-- MAGIC **Volume** é o objeto do Unity Catalog para **arquivos não tabulares ou ainda não carregados** (CSV, JSON, imagens, PDFs...). Ele tem nome de três partes como uma tabela, recebe GRANTs como uma tabela, e é acessado por um caminho:
-- MAGIC ```
-- MAGIC /Volumes/<catálogo>/<schema>/<volume>/<pastas>/<arquivo>
-- MAGIC ```
-- MAGIC | | Tabela | Volume |
-- MAGIC |---|---|---|
-- MAGIC | Guarda | linhas e colunas (Delta) | arquivos de qualquer tipo |
-- MAGIC | Consulta | `SELECT` direto | via `read_files` / `COPY INTO` |
-- MAGIC | Governança | Unity Catalog | Unity Catalog |
-- MAGIC
-- MAGIC Assim como tabelas, volumes podem ser **managed** (padrão, como este) ou **external** (apontando para um bucket seu).

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS espectro.bronze.raw_files
  COMMENT 'Arquivos CSV crus baixados das APIs do IBGE (SIDRA e Localidades) pelo script extract/extrair_sidra.py.';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## ⏸️ Pausa: envie os CSVs para o Volume
-- MAGIC
-- MAGIC A estrutura final deve ficar assim:
-- MAGIC ```
-- MAGIC /Volumes/espectro/bronze/raw_files/
-- MAGIC   sidra/
-- MAGIC     t10145_municipios.csv
-- MAGIC     t10145_brasil_regioes_ufs.csv
-- MAGIC     t10146_brasil_regioes_ufs.csv
-- MAGIC     t10147_municipios.csv
-- MAGIC     t10147_brasil_regioes_ufs.csv
-- MAGIC     t10148_brasil_regioes_ufs.csv
-- MAGIC     t10149_brasil_regioes_ufs.csv
-- MAGIC     t10150_brasil_regioes_ufs.csv
-- MAGIC     t10151_brasil_regioes_ufs.csv
-- MAGIC     t10153_brasil_regioes_ufs.csv
-- MAGIC   localidades/
-- MAGIC     municipios.csv
-- MAGIC ```
-- MAGIC
-- MAGIC **Opção A — pela interface (mais simples):**
-- MAGIC 1. Menu lateral **Catalog** → `espectro` → `bronze` → **Volumes** → `raw_files`.
-- MAGIC 2. **Create directory** → `sidra`. Entre na pasta → **Upload to this volume** → arraste os 10 CSVs de `data/raw/sidra/`.
-- MAGIC 3. Volte, crie a pasta `localidades` e envie `data/raw/localidades/municipios.csv`.
-- MAGIC
-- MAGIC **Opção B — pela Databricks CLI (no terminal, na pasta do projeto):**
-- MAGIC ```bash
-- MAGIC # a pasta de destino precisa existir antes da cópia
-- MAGIC databricks fs mkdir dbfs:/Volumes/espectro/bronze/raw_files/sidra       --profile <seu-perfil>
-- MAGIC databricks fs mkdir dbfs:/Volumes/espectro/bronze/raw_files/localidades --profile <seu-perfil>
-- MAGIC databricks fs cp -r data/raw/sidra       dbfs:/Volumes/espectro/bronze/raw_files/sidra       --overwrite --profile <seu-perfil>
-- MAGIC databricks fs cp -r data/raw/localidades dbfs:/Volumes/espectro/bronze/raw_files/localidades --overwrite --profile <seu-perfil>
-- MAGIC ```
-- MAGIC (`-r` copia a pasta inteira. Os `.json` de `_metadados/` podem ir junto; o `read_files` só lê os `.csv` que indicarmos.)
-- MAGIC (Os `.json` de `_metadados/` não precisam ir: são documentação.)
-- MAGIC
-- MAGIC Depois do upload, rode a célula abaixo para conferir.

-- COMMAND ----------

-- LIST mostra os arquivos de um caminho (Volume ou armazenamento em nuvem).
-- Esperado: 10 arquivos .csv em sidra/.
LIST '/Volumes/espectro/bronze/raw_files/sidra/';

-- COMMAND ----------

LIST '/Volumes/espectro/bronze/raw_files/localidades/';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Duas formas de carregar arquivos em tabelas
-- MAGIC
-- MAGIC | | `read_files` + `CREATE TABLE AS SELECT` (CTAS) | `COPY INTO` |
-- MAGIC |---|---|---|
-- MAGIC | O que é | Função que **lê arquivos como se fossem uma tabela**; o CTAS grava o resultado | Comando de **carga incremental** de arquivos para uma tabela existente |
-- MAGIC | Rodar 2 vezes | `CREATE OR REPLACE` recria a tabela do zero (reprocessa tudo) | **Idempotente**: lembra quais arquivos já carregou e os **pula** |
-- MAGIC | Arquivos novos na pasta | Só entram se você recriar a tabela | Entram na próxima execução (só os novos) |
-- MAGIC | Transformar na leitura | Sim: é um `SELECT` normal (filtros, colunas extras, `_metadata`) | Sim, com `FROM (SELECT ... FROM 'caminho')` |
-- MAGIC | Bom para | Cargas completas, exploração, dados que mudam pouco | Pastas que recebem arquivos novos periodicamente (milhares de arquivos) |
-- MAGIC | "Irmão" contínuo | `CREATE STREAMING TABLE ... FROM STREAM read_files(...)` (Auto Loader) | — |
-- MAGIC
-- MAGIC **No nosso projeto** os dados do Censo 2022 são um retrato único: não chegam arquivos novos. Por isso usamos **`read_files` + CTAS** nas tabelas do SIDRA (recarga completa, simples e explícita) e **`COPY INTO`** na tabela de municípios, só para praticar a diferença.
-- MAGIC
-- MAGIC ### Decisões da Bronze
-- MAGIC - **`inferSchema => false`**: todas as colunas ficam `STRING`. Se o Spark inferisse tipos, a coluna `V` (valor) poderia virar número e o símbolo `-` do IBGE viraria `NULL` **sem ninguém perceber**. Tipar é decisão da Silver, feita de forma consciente.
-- MAGIC - **`escape => '"'`**: o Python grava aspas dentro de texto como `""` (padrão do CSV). O padrão do Spark é `\`, então ajustamos para ler corretamente.
-- MAGIC - **Colunas de auditoria**: `_source_file` (de qual arquivo veio a linha, pela coluna oculta `_metadata`) e `_ingested_at` (quando carregamos). Isso é **linhagem**: dá para rastrear qualquer linha até a origem.
-- MAGIC - **`_rescued_data`**: o `read_files` adiciona automaticamente essa coluna, que guarda dados que não couberam no schema (coluna extra, tipo errado...). Como tudo é `STRING`, ela deve ficar sempre `NULL`. Vamos conferir.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3.1 Espiando antes de carregar
-- MAGIC `read_files` pode ser usada direto num `SELECT`, sem criar nada. Ótimo para explorar um arquivo antes de decidir como carregá-lo.

-- COMMAND ----------

SELECT *
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10145_municipios.csv',
  format      => 'csv',
  header      => true,
  inferSchema => false,
  escape      => '"'
)
LIMIT 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3.2 Tabelas do SIDRA com `read_files` + CTAS
-- MAGIC
-- MAGIC Uma tabela bronze por arquivo. As colunas têm os nomes curtos da API do SIDRA:
-- MAGIC
-- MAGIC | Coluna | Significado |
-- MAGIC |---|---|
-- MAGIC | `NC` / `NN` | Nível territorial: código / nome (1 Brasil, 2 Grande Região, 3 UF, 6 Município) |
-- MAGIC | `MC` / `MN` | Unidade de medida: código / nome (Pessoas, %) |
-- MAGIC | `V` | **Valor** (texto; pode conter símbolos do IBGE como `-`) |
-- MAGIC | `D1C` / `D1N` | Território: código / nome |
-- MAGIC | `D2C` / `D2N` | Variável: código / nome |
-- MAGIC | `D3C` / `D3N` | Ano |
-- MAGIC | `D4C`… / `D5C`… | Classificações (sexo, idade, cor ou raça, curso, instrução), conforme a tabela |
-- MAGIC
-- MAGIC O significado exato de D4/D5 de cada tabela está em `data/raw/sidra/_metadados/t<tabela>_cabecalho.json`. A Silver dará nomes descritivos.

-- COMMAND ----------

-- 10145 — população total e com TEA, por sexo (idade = Total), MUNICÍPIOS
CREATE OR REPLACE TABLE espectro.bronze.sidra_10145_municipios
COMMENT 'Bronze | SIDRA 10145: população residente total e diagnosticada com autismo, por sexo e grupo de idade (só Total). Nível: municípios. Dado cru.'
AS
SELECT
  *,                                           -- todas as colunas do CSV, como STRING
  _metadata.file_path  AS _source_file,        -- linhagem: arquivo de origem
  current_timestamp()  AS _ingested_at         -- linhagem: momento da carga
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10145_municipios.csv',
  format => 'csv', header => true, inferSchema => false, escape => '"'
);

-- COMMAND ----------

-- 10145 — população total e com TEA, por sexo e 22 grupos de idade, BRASIL/REGIÕES/UFs
CREATE OR REPLACE TABLE espectro.bronze.sidra_10145_brasil_regioes_ufs
COMMENT 'Bronze | SIDRA 10145: população residente total e diagnosticada com autismo, por sexo e grupo de idade. Níveis: Brasil, Grandes Regiões, UFs. Dado cru.'
AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10145_brasil_regioes_ufs.csv',
  format => 'csv', header => true, inferSchema => false, escape => '"'
);

-- COMMAND ----------

-- 10147 — população total e com TEA, por cor ou raça, MUNICÍPIOS
-- Atenção: este arquivo tem 1.134 linhas duplicadas (defeito da API, ver Etapa 1).
-- Na Bronze elas FICAM; a Silver deduplica.
CREATE OR REPLACE TABLE espectro.bronze.sidra_10147_municipios
COMMENT 'Bronze | SIDRA 10147: população residente total e diagnosticada com autismo, por cor ou raça. Nível: municípios. Dado cru (contém duplicatas vindas da API).'
AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10147_municipios.csv',
  format => 'csv', header => true, inferSchema => false, escape => '"'
);

-- COMMAND ----------

-- 10147 — população total e com TEA, por cor ou raça, BRASIL/REGIÕES/UFs
CREATE OR REPLACE TABLE espectro.bronze.sidra_10147_brasil_regioes_ufs
COMMENT 'Bronze | SIDRA 10147: população residente total e diagnosticada com autismo, por cor ou raça. Níveis: Brasil, Grandes Regiões, UFs. Dado cru.'
AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10147_brasil_regioes_ufs.csv',
  format => 'csv', header => true, inferSchema => false, escape => '"'
);

-- COMMAND ----------

-- 10146 — estudantes de 6+ anos, total e com TEA, por curso que frequentavam e grupo de idade
CREATE OR REPLACE TABLE espectro.bronze.sidra_10146_brasil_regioes_ufs
COMMENT 'Bronze | SIDRA 10146: estudantes de 6 anos ou mais, total e diagnosticados com autismo, por curso que frequentavam e grupo de idade. Níveis: Brasil, Grandes Regiões, UFs. Dado cru.'
AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10146_brasil_regioes_ufs.csv',
  format => 'csv', header => true, inferSchema => false, escape => '"'
);

-- COMMAND ----------

-- 10148 — estudantes de 6+ anos, total e com TEA, por sexo e grupo de idade
CREATE OR REPLACE TABLE espectro.bronze.sidra_10148_brasil_regioes_ufs
COMMENT 'Bronze | SIDRA 10148: estudantes de 6 anos ou mais, total e diagnosticados com autismo, por sexo e grupo de idade. Níveis: Brasil, Grandes Regiões, UFs. Dado cru.'
AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10148_brasil_regioes_ufs.csv',
  format => 'csv', header => true, inferSchema => false, escape => '"'
);

-- COMMAND ----------

-- 10149 — estudantes de 6+ anos, total e com TEA, por cor ou raça e grupo de idade
CREATE OR REPLACE TABLE espectro.bronze.sidra_10149_brasil_regioes_ufs
COMMENT 'Bronze | SIDRA 10149: estudantes de 6 anos ou mais, total e diagnosticados com autismo, por cor ou raça e grupo de idade. Níveis: Brasil, Grandes Regiões, UFs. Dado cru.'
AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10149_brasil_regioes_ufs.csv',
  format => 'csv', header => true, inferSchema => false, escape => '"'
);

-- COMMAND ----------

-- 10150 — taxa de escolarização (6+ anos), total e com TEA, por sexo e grupo de idade
CREATE OR REPLACE TABLE espectro.bronze.sidra_10150_brasil_regioes_ufs
COMMENT 'Bronze | SIDRA 10150: taxa de escolarização das pessoas de 6 anos ou mais, total e diagnosticadas com autismo, por sexo e grupo de idade. Níveis: Brasil, Grandes Regiões, UFs. Dado cru.'
AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10150_brasil_regioes_ufs.csv',
  format => 'csv', header => true, inferSchema => false, escape => '"'
);

-- COMMAND ----------

-- 10151 — taxa de escolarização (6+ anos), total e com TEA, por cor ou raça e grupo de idade
CREATE OR REPLACE TABLE espectro.bronze.sidra_10151_brasil_regioes_ufs
COMMENT 'Bronze | SIDRA 10151: taxa de escolarização das pessoas de 6 anos ou mais, total e diagnosticadas com autismo, por cor ou raça e grupo de idade. Níveis: Brasil, Grandes Regiões, UFs. Dado cru.'
AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10151_brasil_regioes_ufs.csv',
  format => 'csv', header => true, inferSchema => false, escape => '"'
);

-- COMMAND ----------

-- 10153 — pessoas de 25+ anos, total e com TEA, por sexo e nível de instrução
CREATE OR REPLACE TABLE espectro.bronze.sidra_10153_brasil_regioes_ufs
COMMENT 'Bronze | SIDRA 10153: pessoas de 25 anos ou mais, total e diagnosticadas com autismo, por sexo e nível de instrução. Níveis: Brasil, Grandes Regiões, UFs. Dado cru.'
AS
SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM read_files(
  '/Volumes/espectro/bronze/raw_files/sidra/t10153_brasil_regioes_ufs.csv',
  format => 'csv', header => true, inferSchema => false, escape => '"'
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### 3.3 Municípios com `COPY INTO`
-- MAGIC
-- MAGIC `COPY INTO` carrega para uma tabela **que já existe**. Há dois jeitos de prepará-la:
-- MAGIC - **com schema definido** (`CREATE TABLE ... (col1 STRING, ...)`), ou
-- MAGIC - **vazia, sem colunas**, deixando o `COPY INTO` criar o schema a partir do arquivo com `'mergeSchema' = 'true'`. É o que faremos.
-- MAGIC
-- MAGIC Usamos a forma `FROM (SELECT ... FROM 'caminho')` para também gravar as colunas de auditoria.
-- MAGIC
-- MAGIC Repare: as colunas deste CSV têm hífen (`municipio-id`, `UF-sigla`). Hífen **é permitido** em nome de coluna Delta, mas exige crases no SQL (`` `UF-sigla` ``). A Silver renomeia para snake_case.

-- COMMAND ----------

-- Tabela "placeholder" vazia, sem colunas: o schema virá do arquivo.
CREATE TABLE IF NOT EXISTS espectro.bronze.ibge_municipios
COMMENT 'Bronze | API de Localidades do IBGE (view=nivelado): municípios com microrregião, mesorregião, regiões imediata/intermediária, UF e Grande Região. Dado cru.';

-- COMMAND ----------

COPY INTO espectro.bronze.ibge_municipios
FROM (
  SELECT
    *,
    _metadata.file_path AS _source_file,
    current_timestamp() AS _ingested_at
  FROM '/Volumes/espectro/bronze/raw_files/localidades/'
)
FILEFORMAT     = CSV
FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false', 'escape' = '"')
COPY_OPTIONS   ('mergeSchema' = 'true');

-- O resultado mostra num_affected_rows = 5571 e num_inserted_rows = 5571.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC #### 🧪 Experimento: a idempotência do `COPY INTO`
-- MAGIC Rode **a mesma célula do COPY INTO de novo** (a de cima). O resultado agora será `num_affected_rows = 0`: o `COPY INTO` guarda no log da tabela quais arquivos já carregou e os ignora.
-- MAGIC
-- MAGIC Compare com o CTAS: rodar `CREATE OR REPLACE TABLE ... AS SELECT` de novo **recria** a tabela inteira.
-- MAGIC
-- MAGIC > Para forçar o recarregamento de um arquivo já carregado: `COPY_OPTIONS ('force' = 'true')`, que **duplica** as linhas se a tabela não for recriada antes.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Validação da carga
-- MAGIC
-- MAGIC Toda carga deve ser conferida. Comparamos a contagem de linhas com o que o script da Etapa 1 informou.

-- COMMAND ----------

SELECT 'sidra_10145_municipios'          AS tabela, COUNT(*) AS linhas,  50130 AS esperado FROM espectro.bronze.sidra_10145_municipios
UNION ALL SELECT 'sidra_10145_brasil_regioes_ufs', COUNT(*),   6534 FROM espectro.bronze.sidra_10145_brasil_regioes_ufs
UNION ALL SELECT 'sidra_10146_brasil_regioes_ufs', COUNT(*),   5940 FROM espectro.bronze.sidra_10146_brasil_regioes_ufs
UNION ALL SELECT 'sidra_10147_municipios',         COUNT(*), 101394 FROM espectro.bronze.sidra_10147_municipios
UNION ALL SELECT 'sidra_10147_brasil_regioes_ufs', COUNT(*),    594 FROM espectro.bronze.sidra_10147_brasil_regioes_ufs
UNION ALL SELECT 'sidra_10148_brasil_regioes_ufs', COUNT(*),   1485 FROM espectro.bronze.sidra_10148_brasil_regioes_ufs
UNION ALL SELECT 'sidra_10149_brasil_regioes_ufs', COUNT(*),   2970 FROM espectro.bronze.sidra_10149_brasil_regioes_ufs
UNION ALL SELECT 'sidra_10150_brasil_regioes_ufs', COUNT(*),    990 FROM espectro.bronze.sidra_10150_brasil_regioes_ufs
UNION ALL SELECT 'sidra_10151_brasil_regioes_ufs', COUNT(*),   1980 FROM espectro.bronze.sidra_10151_brasil_regioes_ufs
UNION ALL SELECT 'sidra_10153_brasil_regioes_ufs', COUNT(*),   1485 FROM espectro.bronze.sidra_10153_brasil_regioes_ufs
UNION ALL SELECT 'ibge_municipios',                COUNT(*),   5571 FROM espectro.bronze.ibge_municipios
ORDER BY tabela;

-- Todas as linhas devem ter linhas = esperado.

-- COMMAND ----------

-- _rescued_data deve estar sempre NULL (nada ficou fora do schema).
-- count_if conta as linhas em que a condição é verdadeira.
SELECT
  count_if(_rescued_data IS NOT NULL) AS linhas_com_dado_resgatado,
  count(DISTINCT _source_file)        AS arquivos_de_origem
FROM espectro.bronze.sidra_10145_municipios;

-- COMMAND ----------

-- Prévia do que a Silver vai tratar: quais valores NÃO numéricos existem na coluna V?
-- try_cast devolve NULL (em vez de erro) quando a conversão falha.
SELECT V AS valor_nao_numerico, COUNT(*) AS ocorrencias
FROM espectro.bronze.sidra_10147_municipios
WHERE try_cast(V AS DOUBLE) IS NULL
GROUP BY V;

-- COMMAND ----------

-- Prévia das duplicatas da 10147 (esperado: 1134 linhas excedentes, 63 municípios).
SELECT
  COUNT(*) - COUNT(DISTINCT NC, D1C, D2C, D4C) AS linhas_duplicadas,
  COUNT(DISTINCT CASE WHEN dup > 1 THEN D1C END) AS municipios_afetados
FROM (
  SELECT *, COUNT(*) OVER (PARTITION BY NC, D1C, D2C, D4C) AS dup
  FROM espectro.bronze.sidra_10147_municipios
);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Explorando os metadados das tabelas

-- COMMAND ----------

SHOW TABLES IN espectro.bronze;

-- COMMAND ----------

-- DESCRIBE TABLE EXTENDED mostra colunas, tipos e detalhes: dono, local de armazenamento,
-- tipo (MANAGED), provedor (delta) e o comentário da tabela.
DESCRIBE TABLE EXTENDED espectro.bronze.sidra_10145_municipios;

-- COMMAND ----------

-- DESCRIBE DETAIL traz informações físicas do Delta: número de arquivos, tamanho em bytes etc.
DESCRIBE DETAIL espectro.bronze.ibge_municipios;

-- COMMAND ----------

-- DESCRIBE HISTORY mostra as operações registradas no log do Delta.
-- Esperado: versão 0 = CREATE TABLE (placeholder vazio), versão 1 = COPY INTO (5571 linhas).
-- Se você fez o experimento de rodar o COPY INTO de novo, NÃO aparece uma versão 2:
-- sem arquivos novos não há nada a gravar, então nenhum commit é feito no log.
DESCRIBE HISTORY espectro.bronze.ibge_municipios;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## ✅ Fim da Bronze
-- MAGIC - 11 tabelas Delta em `espectro.bronze`, com os dados em colunas `STRING` mais `_source_file` e `_ingested_at` (`TIMESTAMP`).
-- MAGIC - As 10 tabelas criadas com `read_files` têm também `_rescued_data` (sempre `NULL` aqui). A `ibge_municipios`, carregada com `COPY INTO`, **não tem**: essa coluna é adicionada automaticamente pelo `read_files` (e pelo Auto Loader), não pelo `COPY INTO`.
-- MAGIC - Nenhum dado foi alterado: duplicatas e símbolos do IBGE continuam lá, de propósito.
-- MAGIC - Próximo notebook: **02_silver.sql** (limpeza, tipagem, nomes em snake_case e documentação).

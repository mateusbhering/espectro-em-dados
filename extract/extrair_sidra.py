"""
Espectro em Dados — Etapa 1: Extração (local)
==============================================

Baixa do IBGE as tabelas do Censo Demográfico 2022 sobre pessoas diagnosticadas
com Transtorno do Espectro Autista (TEA) e a lista de municípios, salvando tudo
em CSV dentro de `data/raw/`.

REGRA DESTA ETAPA: nenhum tratamento de dados.
  - Os valores são gravados exatamente como a API devolve, inclusive os
    símbolos especiais do IBGE ("-", "...", "X", ".."). Quem decide o que eles
    significam é a camada Silver.
  - Todas as colunas são gravadas como texto. Tipar é trabalho da Silver.
  - A única "transformação" é de formato: JSON -> CSV, uma linha por registro.

Por que separar extração de tratamento?
  Na arquitetura medalhão, a camada Bronze guarda o dado cru, fiel à fonte.
  Se descobrirmos um erro na limpeza, conseguimos reprocessar a partir do cru
  sem precisar baixar tudo de novo (e a fonte pode até ter mudado).

Fontes:
  - API SIDRA (valores):    https://apisidra.ibge.gov.br/values/...
  - API de Agregados (metadados das tabelas):
        https://servicodados.ibge.gov.br/api/v3/agregados/{tabela}/metadados
  - API de Localidades (municípios):
        https://servicodados.ibge.gov.br/api/v1/localidades/municipios?view=nivelado

Como rodar (Python 3.9+, só biblioteca padrão; não precisa instalar nada):
    python extract/extrair_sidra.py

Saída:
    data/raw/sidra/t{tabela}_{recorte}.csv       -> valores das tabelas
    data/raw/sidra/_metadados/t{tabela}.json     -> metadados (variáveis, categorias)
    data/raw/sidra/_metadados/t{tabela}_cabecalho.json -> significado das colunas D1C, D1N...
    data/raw/localidades/municipios.csv          -> dimensão de municípios
"""

from __future__ import annotations

import csv
import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuração de caminhos
# ---------------------------------------------------------------------------
# A pasta do projeto é a "mãe" da pasta extract/. Assim o script funciona não
# importa de onde você o execute.
PROJETO = Path(__file__).resolve().parent.parent
DIR_SIDRA = PROJETO / "data" / "raw" / "sidra"
DIR_META = DIR_SIDRA / "_metadados"
DIR_LOCALIDADES = PROJETO / "data" / "raw" / "localidades"

API_SIDRA = "https://apisidra.ibge.gov.br/values"
API_AGREGADOS = "https://servicodados.ibge.gov.br/api/v3/agregados"
API_LOCALIDADES = "https://servicodados.ibge.gov.br/api/v1/localidades"

# User-Agent genérico: algumas APIs públicas recusam requisições sem ele.
HEADERS = {"User-Agent": "espectro-em-dados/1.0 (projeto de estudo)"}

# Códigos das 5 Grandes Regiões (1=Norte, 2=Nordeste, 3=Sudeste, 4=Sul,
# 5=Centro-Oeste). Usados para "fatiar" pedidos por município.
REGIOES = [1, 2, 3, 4, 5]

# ---------------------------------------------------------------------------
# O que baixar
# ---------------------------------------------------------------------------
# Cada item descreve UM arquivo CSV de saída.
#
# Anatomia de uma URL da API SIDRA (cada pedaço é "/chave/valor"):
#   /t/10145            -> tabela
#   /n1/all             -> nível territorial (n1=Brasil, n2=Grande Região,
#                          n3=UF, n6=Município) e quais unidades ("all" = todas)
#   /v/all              -> variáveis ("all" = todas da tabela)
#   /p/all              -> períodos (aqui só existe 2022)
#   /c2/all             -> classificação 2 (Sexo), todas as categorias
#   /c58/95253          -> classificação 58 (Grupo de idade), só a categoria
#                          95253 = "Total"
#
# LIMITE IMPORTANTE: a API devolve no máximo 100.000 valores por chamada.
# Por isso:
#   - nos municípios (5.570 unidades) pedimos só os recortes de que vamos
#     precisar e, quando necessário, fatiamos por Grande Região
#     ("n6/in n2 1" = municípios DENTRO da região 1);
#   - o detalhe completo (todas as idades, cursos etc.) fica para Brasil,
#     regiões e UFs (n1, n2, n3), que são só 33 unidades.
BRASIL_REGIOES_UFS = "n1/all/n2/all/n3/all"

DOWNLOADS = [
    # --- 10145: população total e com autismo, por sexo e grupo de idade ---
    # Municípios: sexo completo, mas só "idade = Total". Esta é a base da
    # prevalência municipal e também a fonte da POPULAÇÃO TOTAL por município
    # (variável 93), então numerador e denominador vêm da mesma tabela.
    {
        "tabela": 10145,
        "recorte": "municipios",
        "territorio": "n6",
        "filtros": "v/all/p/all/c2/all/c58/95253",
        "fatiar_por_regiao": False,  # 5.570 x 3 var x 3 sexos ~ 50 mil valores
    },
    # Brasil/regiões/UFs com todas as faixas etárias (pirâmide etária).
    {
        "tabela": 10145,
        "recorte": "brasil_regioes_ufs",
        "territorio": BRASIL_REGIOES_UFS,
        "filtros": "v/all/p/all/c2/all/c58/all",
    },
    # --- 10147: população total e com autismo, por cor ou raça ---
    # 5.570 x 3 var x 6 categorias ~ 100 mil, no limite, então fatiamos.
    # ATENÇÃO (comportamento da API observado em 12/2026): o filtro
    # "in n2 1" (região Norte) devolve 63 municípios repetidos (62 do TO e
    # Guajará-Mirim/RO), com linhas 100% idênticas. Pela regra da Bronze, NÃO
    # removemos aqui: a deduplicação é feita, e documentada, na Silver.
    {
        "tabela": 10147,
        "recorte": "municipios",
        "territorio": "n6",
        "filtros": "v/all/p/all/c86/all",
        "fatiar_por_regiao": True,
    },
    {
        "tabela": 10147,
        "recorte": "brasil_regioes_ufs",
        "territorio": BRASIL_REGIOES_UFS,
        "filtros": "v/all/p/all/c86/all",
    },
    # --- Educação: só Brasil/regiões/UFs ---
    # 10148: estudantes (6+ anos), total e com autismo, por sexo e idade
    {"tabela": 10148, "recorte": "brasil_regioes_ufs", "territorio": BRASIL_REGIOES_UFS,
     "filtros": "v/all/p/all/c2/all/c58/all"},
    # 10150: taxa de escolarização (6+ anos), total e com autismo, por sexo e idade
    {"tabela": 10150, "recorte": "brasil_regioes_ufs", "territorio": BRASIL_REGIOES_UFS,
     "filtros": "v/all/p/all/c2/all/c58/all"},
    # 10153: pessoas de 25+ anos, total e com autismo, por sexo e nível de instrução
    {"tabela": 10153, "recorte": "brasil_regioes_ufs", "territorio": BRASIL_REGIOES_UFS,
     "filtros": "v/all/p/all/c2/all/c1568/all"},
    # --- Opcionais (confirmadas) ---
    # 10146: estudantes por curso que frequentavam e grupo de idade
    {"tabela": 10146, "recorte": "brasil_regioes_ufs", "territorio": BRASIL_REGIOES_UFS,
     "filtros": "v/all/p/all/c11322/all/c58/all"},
    # 10149: estudantes por cor ou raça e grupo de idade
    {"tabela": 10149, "recorte": "brasil_regioes_ufs", "territorio": BRASIL_REGIOES_UFS,
     "filtros": "v/all/p/all/c86/all/c58/all"},
    # 10151: taxa de escolarização por cor ou raça e grupo de idade
    {"tabela": 10151, "recorte": "brasil_regioes_ufs", "territorio": BRASIL_REGIOES_UFS,
     "filtros": "v/all/p/all/c86/all/c58/all"},
]


# ---------------------------------------------------------------------------
# Funções auxiliares
# ---------------------------------------------------------------------------
def baixar_json(url: str, tentativas: int = 4) -> object:
    """Faz GET em `url` e devolve o JSON, com novas tentativas.

    A API do IBGE às vezes demora ou devolve erro 5xx. Esperar um pouco e
    tentar de novo ("backoff exponencial": 2s, 4s, 8s...) costuma resolver.
    """
    # Espaços na URL (ex.: "in n2 1") precisam virar %20.
    url = urllib.parse.quote(url, safe=":/?&=,")
    for tentativa in range(1, tentativas + 1):
        try:
            req = urllib.request.Request(url, headers=HEADERS)
            with urllib.request.urlopen(req, timeout=180) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as erro:
            # Erros 4xx (ex.: 400 Bad Request) significam que o PEDIDO está
            # errado: tentar de novo não adianta, então falhamos na hora.
            if 400 <= erro.code < 500:
                raise RuntimeError(f"Pedido inválido ({erro.code}) para {url}") from erro
            if tentativa == tentativas:
                raise RuntimeError(f"Falha ao baixar {url}: {erro}") from erro
            espera = 2 ** tentativa
            print(f"    ! erro ({erro}); nova tentativa em {espera}s...")
            time.sleep(espera)
        except Exception as erro:  # rede, timeout, JSON inválido...
            if tentativa == tentativas:
                raise RuntimeError(f"Falha ao baixar {url}: {erro}") from erro
            espera = 2 ** tentativa
            print(f"    ! erro ({erro}); nova tentativa em {espera}s...")
            time.sleep(espera)
    raise AssertionError("inalcançável")


def salvar_csv(linhas: list[dict], destino: Path) -> None:
    """Grava uma lista de dicionários em CSV (UTF-8, separador vírgula).

    Usamos o módulo csv (e não "','.join") porque ele coloca aspas
    automaticamente quando o texto tem vírgula ou aspas, como em
    "Alta Floresta D'Oeste - RO" ou "Sem instrução e fundamental incompleto".
    """
    destino.parent.mkdir(parents=True, exist_ok=True)
    colunas = list(linhas[0].keys())
    with destino.open("w", newline="", encoding="utf-8") as f:
        escritor = csv.DictWriter(f, fieldnames=colunas)
        escritor.writeheader()
        escritor.writerows(linhas)


def baixar_tabela_sidra(item: dict) -> None:
    """Baixa um item de DOWNLOADS e salva o CSV correspondente."""
    tabela, recorte = item["tabela"], item["recorte"]

    # Lista de "pedaços" de território a pedir: um só, ou um por região.
    if item.get("fatiar_por_regiao"):
        # "n6/in n2 3" = municípios (n6) DENTRO da Grande Região 3 (Sudeste)
        territorios = [f"{item['territorio']}/in n2 {r}" for r in REGIOES]
    elif item["territorio"] == "n6":
        territorios = ["n6/all"]  # todos os municípios de uma vez
    else:
        territorios = [item["territorio"]]

    cabecalho: dict | None = None
    registros: list[dict] = []
    for territorio in territorios:
        url = f"{API_SIDRA}/t/{tabela}/{territorio}/{item['filtros']}"
        print(f"  GET {url}")
        resposta = baixar_json(url)

        # A API devolve uma lista em que o PRIMEIRO elemento é um "dicionário
        # de colunas" (ex.: {"D1C": "Município (Código)", ...}) e os demais são
        # os dados. Separamos os dois.
        cabecalho = resposta[0]
        registros.extend(resposta[1:])
        time.sleep(0.5)  # gentileza com a API pública

    destino = DIR_SIDRA / f"t{tabela}_{recorte}.csv"
    salvar_csv(registros, destino)

    # Guardamos o dicionário de colunas à parte: o CSV mantém os nomes curtos
    # da API (NC, NN, V, D1C...), que são válidos como nomes de coluna Delta.
    # A Silver vai usar este arquivo para dar nomes significativos.
    caminho_cab = DIR_META / f"t{tabela}_cabecalho.json"
    caminho_cab.parent.mkdir(parents=True, exist_ok=True)
    caminho_cab.write_text(json.dumps(cabecalho, ensure_ascii=False, indent=2), encoding="utf-8")

    print(f"  -> {destino.relative_to(PROJETO)}  ({len(registros):,} linhas)")


def baixar_metadados(tabela: int) -> None:
    """Salva os metadados oficiais da tabela (nome, variáveis, categorias).

    Não vão para o Databricks como dado analítico, mas documentam a fonte e
    ajudam a escrever os COMMENT ON da camada Silver.
    """
    destino = DIR_META / f"t{tabela}.json"
    meta = baixar_json(f"{API_AGREGADOS}/{tabela}/metadados")
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")


def baixar_municipios() -> None:
    """Baixa a lista de municípios no formato 'nivelado' (já plano, 1 linha
    por município, com UF e região). Nenhuma coluna é alterada."""
    url = f"{API_LOCALIDADES}/municipios?view=nivelado"
    print(f"  GET {url}")
    municipios = baixar_json(url)
    destino = DIR_LOCALIDADES / "municipios.csv"
    salvar_csv(municipios, destino)
    print(f"  -> {destino.relative_to(PROJETO)}  ({len(municipios):,} linhas)")


# ---------------------------------------------------------------------------
# Execução
# ---------------------------------------------------------------------------
def main() -> int:
    print("== Tabelas SIDRA ==")
    for item in DOWNLOADS:
        print(f"[{item['tabela']} / {item['recorte']}]")
        baixar_tabela_sidra(item)

    print("\n== Metadados ==")
    for tabela in sorted({item["tabela"] for item in DOWNLOADS}):
        baixar_metadados(tabela)
        print(f"  t{tabela}.json ok")

    print("\n== Localidades ==")
    baixar_municipios()

    print("\nConcluído. Arquivos em data/raw/")
    return 0


if __name__ == "__main__":
    sys.exit(main())

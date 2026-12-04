# Abstenção eleitoral no Brasil (TSE 2012 a 2024 + IBGE): Big Data, Partes 1 e 2

> **Relatório integrado (PDF):** **[`reports/relatorio.pdf`](reports/relatorio.pdf)**
>
> Versões alternativas: [`reports/relatorio.docx`](reports/relatorio.docx) | [`reports/relatorio.md`](reports/relatorio.md) | [Relatório da Parte 1 (`reports/relatorio_parte1.md`)](reports/relatorio_parte1.md)

Projeto da disciplina de Big Data sobre comparecimento e abstenção nas eleições brasileiras. A base é o perfil de comparecimento e abstenção do TSE, cruzado com população, PIB e lista de municípios do IBGE.

A Parte 1 (coleta, EDA, limpeza e visualizações) trata 2018 a 2024 com pandas e DuckDB: 31.633.820 linhas, 8,3 GB em CSV. A Parte 2 leva a série de 2012 a 2024 para um cluster Hadoop e Spark em Docker, organiza os dados em camadas Bronze, Silver e Gold (esquema estrela com 43.404.730 células de perfil na fato), publica uma amostra de 1% da fato e as tabelas agregadas no Supabase (PostgreSQL) e no MongoDB Atlas, mostra tudo num painel Streamlit e mede o desempenho de cada tecnologia em 12 experimentos. A Bronze tem 57.763.381 linhas brutas, contando o perfil do eleitorado de 2024, que entra como fonte complementar para passar de 50 milhões.

As perguntas de pesquisa estão na [ficha de proposta](reports/ficha_proposta.md). As respostas, as medidas e a recomendação de tecnologia estão no [relatório integrado](reports/relatorio.pdf). O vocabulário do projeto está no [glossário](GLOSSARY.md), e a decisão sobre o recorte, no [ADR 0001](docs/adr/0001-recorte-amostra-estratificada.md).

## Estrutura

| Pasta | Conteúdo |
|---|---|
| `data/` | Dados brutos, tratados e de serviço (`bronze/`, `silver/`, `gold/`, `gold/servico/`, `benchmarks/`). Não vai para o Git. |
| `src/` | Pipeline pandas da Parte 1: `coleta.py`, `ibge.py`, `limpeza.py`, `agregacao.py`, `graficos.py`, `eleitorado.py` (plano B), `graficos_p2.py` (figuras da Parte 2) e `config.py`. |
| `hdfs/` | Ingestão da Bronze no HDFS (`ingestao.py`), configuração do cluster (`conf/`, `README.md`) e relatório do `fsck`. |
| `spark/` | Silver em PySpark (`silver.py`), esquemas explícitos, sessão e validação contra a referência pandas. `spark/conf/` tem o `spark-defaults.conf`. |
| `warehouse/` | Gold: construção do esquema estrela (`gold.py`), as dez consultas (`consultas.sql`), o modelo (`modelo.dbml`) e o sorteio do recorte (`recorte.py`). |
| `supabase/` | `schema.sql`, `indices.sql`, `consultas.sql`, carga por `COPY` (`carga.py`), planos de execução e `tamanho.csv`. |
| `mongodb/` | Modelo de documentos (`documentos.py`), carga (`carga.py`), pipelines de agregação C1 a C10 (`pipelines.py`), planos e `tamanho.json`. |
| `app/` | Painel Streamlit (`streamlit_app.py`), consultas, fontes, gráficos, malha das UFs e `requirements.txt` do deploy. |
| `benchmarks/` | Plano de testes, experimentos E1 a E12, medição, resumo e `resultados.csv` (uma linha por execução). |
| `docker/` e `docker-compose.yml` | Imagem única do cluster e os oito serviços (NameNode, dois DataNodes, ResourceManager, dois NodeManagers, History Server e `jupyter`). |
| `notebooks/` | `etapa1.ipynb` (Parte 1) e `01_ingestao` a `06_visualizacoes` (Parte 2). |
| `scripts/` | Teste das conexões com as nuvens, conferências do recorte e utilitários. |
| `reports/` | Relatório integrado (`relatorio.md`, `.docx`, `.pdf`), relatório da Parte 1, dicionários, validações, consultas da Gold e figuras. |
| `tests/` | Testes com pytest e uma amostra pequena do TSE em `tests/fixtures/`. `tests/spark/` roda no contêiner. |
| `docs/` | Decisões da Etapa 2, ADR do recorte e planos de trabalho. |

## Subir o ambiente

O cluster usa o Docker Desktop com 10 GB de memória e 6 CPUs (arquivo `.wslconfig`), num host com 16 GB de RAM e cerca de 120 GB livres em disco. Os serviços somam mais memória que isso nos limites, mas não chegam ao pico juntos.

```bash
docker compose up -d --build     # na primeira subida o NameNode é formatado e /datalake é criado no HDFS
docker compose ps                # os oito serviços devem ficar "healthy"
docker compose exec jupyter python /repo/scripts/cluster_smoke.py
```

Interfaces enquanto o cluster estiver no ar (todas só em `127.0.0.1`):

| Serviço | Endereço |
|---|---|
| JupyterLab (sem token) | `http://localhost:8888` |
| HDFS NameNode | `http://localhost:9870` |
| YARN ResourceManager | `http://localhost:8088` |
| Spark History Server | `http://localhost:18080` |

Para parar sem perder os dados, use `docker compose stop`. Não use `docker compose down -v`, que apaga os volumes do HDFS e do metastore. Versões (Hadoop 3.3.6, Spark 3.5.5, Java 11, Python 3.11), memória e núcleos de cada serviço estão em [hdfs/README.md](hdfs/README.md). Só um notebook ou script com Spark pode estar aberto por vez, porque o metastore Derby aceita uma JVM.

## Executar o pipeline, do download à Gold

Os comandos rodam na raiz do repositório. Os do host usam o Git Bash no Windows (`.venv/Scripts/python.exe`; no Linux ou macOS, `.venv/bin/python`). Os do contêiner levam o prefixo `MSYS_NO_PATHCONV=1 docker compose exec -T jupyter`, que no Git Bash evita a conversão de caminhos.

1. Host: criar o ambiente com Python 3.11 e baixar as tabelas do IBGE.

   ```bash
   uv venv --python 3.11 .venv
   uv pip install --python .venv/Scripts/python.exe -r requirements.txt
   .venv/Scripts/python.exe src/ibge.py
   ```

2. Contêiner: baixar os ZIPs do TSE (2012 a 2024), gravar os CSVs no HDFS em `/datalake/bronze/tse/ano=AAAA/` com um manifesto por ano e verificar os blocos. Se a série de comparecimento somar menos de 50 milhões de linhas, a ingestão acrescenta sozinha o perfil do eleitorado de 2024 (plano B).

   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T jupyter python /repo/hdfs/ingestao.py
   MSYS_NO_PATHCONV=1 docker compose exec namenode hdfs fsck /datalake/bronze
   ```

3. Contêiner: Silver em PySpark (Parquet zstd particionado por `ano` e `sg_uf`) e validação contra a referência pandas da Parte 1, `reports/referencia_silver_pandas.csv`, que já vem no repositório. Para regerar a referência, rode no host `src/coleta.py`, `src/limpeza.py --anos 2012 2014 2016 2018 2020 2022 2024` e `src/limpeza.py --referencia`.

   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T jupyter python /repo/spark/silver.py
   MSYS_NO_PATHCONV=1 docker compose exec -T jupyter python /repo/spark/validar_silver.py
   ```

4. Contêiner: Gold (esquema estrela, três agregadas e as consultas C1 a C10, gravadas em `reports/consultas_gold/`) e o recorte estratificado de 1% para a camada de serviço.

   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T jupyter python /repo/warehouse/gold.py
   MSYS_NO_PATHCONV=1 docker compose exec -T jupyter python /repo/warehouse/recorte.py --fracao 0.010
   ```

5. Host: carga nas nuvens (próxima seção) e validação cruzada das dez consultas. A primeira fase roda no contêiner e grava os resultados do Spark. A segunda roda no host e compara com o Supabase e o MongoDB.

   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T jupyter python /repo/benchmarks/validar_consultas.py spark
   .venv/Scripts/python.exe -m benchmarks.validar_consultas host
   ```

6. Benchmarks: cada experimento diz onde roda (`benchmarks/plano_testes.md`). Pandas, DuckDB, Supabase e MongoDB rodam no host, e o Spark no contêiner. Os resultados são acrescentados a `benchmarks/resultados.csv`.

   ```bash
   .venv/Scripts/python.exe -m benchmarks.experimentos E1 --tecnologias pandas,duckdb
   MSYS_NO_PATHCONV=1 docker compose exec -T jupyter python -m benchmarks.experimentos E2
   .venv/Scripts/python.exe -m benchmarks.resumo
   ```

7. Host: figuras da Parte 2 (`reports/figuras/p2_*.png` e o mapa interativo).

   ```bash
   .venv/Scripts/python.exe src/graficos_p2.py
   ```

8. Notebooks da Parte 2. O 06 roda no host (usa `geopandas` e `plotly`); os outros, no contêiner:

   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -T jupyter jupyter nbconvert --to notebook --execute --inplace /repo/notebooks/01_ingestao.ipynb
   .venv/Scripts/python.exe -m jupyter nbconvert --to notebook --execute --inplace notebooks/06_visualizacoes.ipynb
   ```

   Cada notebook traz no início o comando, os pré-requisitos e a ordem (01 a 05).

A Parte 1 continua reproduzível sozinha, só com o host: `src/coleta.py --anos 2018 2020 2022 2024`, `src/ibge.py`, `src/limpeza.py`, `src/agregacao.py`, `src/graficos.py` e o notebook `etapa1.ipynb` (kernel `bigdata-tse`, registrado com `python -m ipykernel install --user --name bigdata-tse`). Todos os passos podem ser repetidos: a coleta pula ZIPs válidos, a ingestão regrava cada ano e a limpeza regrava cada partição.

## Camada de serviço: Supabase e MongoDB Atlas

As cargas rodam no host e leem `data/gold/servico/`, que o passo 4 gerou. As credenciais ficam em `.env`, que está no `.gitignore` e nunca deve ser versionado. Copie `.env.example` para `.env` e preencha:

- `SUPABASE_DB_URL` (usuário `etl_carga`, escrita) e `SUPABASE_DB_URL_LEITURA` (usuário `painel_leitura`, somente leitura), com a string do pooler.
- `MONGODB_URI` (usuário `etl_carga`) e `MONGODB_URI_LEITURA` (usuário `painel_leitura`), mais `MONGODB_DB=dw_abstencao`.

Os quatro usuários não vêm prontos: crie-os uma vez, nos painéis dos dois serviços, antes da primeira carga. As senhas abaixo são marcadores (`<senha>`); coloque as verdadeiras só no `.env` e no `.streamlit/secrets.toml`.

No Supabase, abra o SQL Editor com o usuário dono do projeto (`postgres`, que se torna membro de `etl_carga` na segunda linha, requisito do `alter default privileges for role`) e rode:

```sql
-- usuário de carga: dono do esquema dw
create role etl_carga login password '<senha>';
grant etl_carga to postgres;                      -- permite criar o esquema em nome dele
create schema if not exists dw authorization etl_carga;

-- usuário do painel: só lê, com transações somente leitura e limite de 60 s por consulta
create role painel_leitura login password '<senha>';
grant usage on schema dw to painel_leitura;
grant select on all tables in schema dw to painel_leitura;
-- tabelas que o etl_carga criar depois (as cargas recriam as tabelas) também ficam legíveis
alter default privileges for role etl_carga in schema dw grant select on tables to painel_leitura;
alter role painel_leitura set default_transaction_read_only = on;
alter role painel_leitura set statement_timeout = '60s';
```

O `supabase.carga` apaga e recria as tabelas a cada execução, então ele repete o `grant usage` e o `grant select` no fim da carga. Nas strings de conexão do pooler, o usuário leva o código do projeto: `etl_carga.<ref>` e `painel_leitura.<ref>`.

No MongoDB Atlas, em Database Access, crie dois usuários com senha: `etl_carga` com a função `readWrite` no banco `dw_abstencao` e `painel_leitura` com a função `read` no mesmo banco (no diálogo "Add New Database User", remova a função padrão "Read and write to any database" e use "Specific Privileges"). Em Network Access, libere o IP da máquina que roda as cargas. O Streamlit Community Cloud não tem IP fixo, então o painel publicado só consegue ler o Atlas com `0.0.0.0/0` na lista, o que é aceitável aqui porque o usuário do painel só lê e os dados são públicos. Depois de preencher o `.env`, o `scripts/testar_conexoes.py` confere se os dois usuários de leitura conseguem ler e se a escrita é recusada.

```bash
.venv/Scripts/python.exe scripts/testar_conexoes.py   # confere acesso e a recusa de escrita pelos usuários de leitura
.venv/Scripts/python.exe -m supabase.carga            # schema.sql, dimensões, fato, agregadas e índices (cerca de 18 s)
.venv/Scripts/python.exe -m mongodb.carga             # cinco coleções e índices (cerca de 8,5 min no M0)
```

O recorte é a mesma amostra estratificada nos dois bancos (fração 0,010, semente 42, 434.717 linhas). As dimensões e as agregadas vão completas. Os planos gratuitos limitam o Supabase a 500 MB (e pausam o projeto após 7 dias sem uso) e o MongoDB Atlas M0 a 512 MB, contados sem compressão. Detalhes em [reports/recorte.md](reports/recorte.md).

## Painel Streamlit

O painel lê as duas nuvens com os usuários somente leitura e tem seletor de fonte, filtros aplicados na consulta, três abas (Visão geral, Análises e Desempenho), tempo de resposta de cada consulta, `st.cache_data` com TTL e conexões em `st.cache_resource`.

Para rodar local, crie `.streamlit/secrets.toml` a partir de `.streamlit/secrets.toml.example` (o arquivo está no `.gitignore`) e execute:

```bash
.venv/Scripts/python.exe -m streamlit run app/streamlit_app.py
```

Painel publicado: `<a preencher no deploy>`.

Para o deploy no Streamlit Community Cloud: arquivo principal `app/streamlit_app.py`, Python 3.11 ou 3.12, dependências em `app/requirements.txt`. Em "Secrets", cole a seção `[supabase]` com `url` e a seção `[mongodb]` com `uri` e `db`, usando os usuários `painel_leitura` (o layout está em `.streamlit/secrets.toml.example`). Como o Supabase gratuito pausa depois de 7 dias sem uso, acesse o painel na véspera da apresentação.

## Tempo e espaço medidos

Parte 2, medida num host com AMD Ryzen 5 5600H e 15,4 GB de RAM, com o cluster em Docker (6 vCPU, 10 GB):

| Passo | Onde | Tempo | Espaço gerado |
|---|---|---|---|
| Ingestão da Bronze (`hdfs/ingestao.py`) | contêiner | cerca de 25 min | 14,27 GiB no HDFS (28,5 GiB com replicação 2) |
| Silver (`spark/silver.py`) | contêiner, YARN | 804 s | 378,5 MiB |
| Gold (`warehouse/gold.py`) | contêiner, YARN | 357 s, mais 55 s nas dez consultas | 218,5 MiB |
| Recorte e exportação (`warehouse/recorte.py`) | contêiner | 40 s | 2,6 MiB de Parquet na fato do recorte |
| Carga no Supabase | host | 17,5 s | 89,21 MB (`pg_database_size`) |
| Carga no MongoDB Atlas | host | 510 s | 304,00 MB entre dados e índices sem compressão |
| Benchmarks E1 a E12 | host e contêiner | 1 execução fria e 5 quentes por configuração | `benchmarks/resultados.csv` (888 linhas) |

Parte 1, quatro anos, numa máquina com 15,4 GB de RAM e banda larga doméstica:

| Passo | Tempo | Disco gerado |
|---|---|---|
| Ambiente (`uv`) | cerca de 10 s | cerca de 1 GB em `.venv/` |
| `coleta.py`, quatro anos | cerca de 8 a 10 min | 666 MB de ZIPs, 8,3 GB de CSVs, 217 MB de Parquet |
| `ibge.py` | cerca de 5 s | cerca de 1 MB |
| `limpeza.py`, quatro anos | 7 a 12 min | 197 MB de silver |
| `agregacao.py` | menos de 10 s | 1,9 MB de gold |
| `graficos.py` | cerca de 1 min | nove PNG e cerca de 21 MB de malhas do IBGE |

## Testes

```bash
.venv/Scripts/python.exe -m pytest -q                  # host; os testes de nuvem usam o .env e são pulados sem ele
MSYS_NO_PATHCONV=1 docker compose exec -T jupyter python -m pytest /repo/tests/spark -q -p no:cacheprovider --rootdir=/repo
```

A suíte do host passa com 191 testes e 1 pulado. O pulado é o módulo de `tests/spark/`, que só roda no contêiner, onde o PySpark está instalado.

## Relatório

- **Relatório integrado em PDF:** **[`reports/relatorio.pdf`](reports/relatorio.pdf)**
- **Relatório integrado em DOCX:** [`reports/relatorio.docx`](reports/relatorio.docx)
- **Fonte em Markdown:** [`reports/relatorio.md`](reports/relatorio.md)
- **Relatório original da Parte 1:** [`reports/relatorio_parte1.md`](reports/relatorio_parte1.md)

O relatório integrado é escrito em `reports/relatorio.md`. O DOCX vem do pypandoc, com o estilo de `reports/referencia_relatorio.docx` (margens e tamanhos de fonte), e o PDF (`reports/relatorio.pdf`) é exportado pelo Word:

```bash
cd reports
../.venv/Scripts/python.exe -c "import pypandoc; pypandoc.convert_file('relatorio.md', 'docx', outputfile='relatorio.docx', extra_args=['--resource-path=.', '--reference-doc=referencia_relatorio.docx'])"
```

Depois, no Word: abrir `relatorio.docx` e salvar como PDF. O relatório da Parte 1 original está em `reports/relatorio_parte1.md`.

## Entregáveis

| Item do enunciado | Onde está |
|---|---|
| Notebooks | [`notebooks/01_ingestao` a `06_visualizacoes`](notebooks/), mais a Parte 1 revisada em [`etapa1.ipynb`](notebooks/etapa1.ipynb) |
| Relatório integrado (até 20 páginas, sem anexos) | **[`reports/relatorio.pdf`](reports/relatorio.pdf)**, [`reports/relatorio.docx`](reports/relatorio.docx) e [`reports/relatorio.md`](reports/relatorio.md); [relatório da Parte 1](reports/relatorio_parte1.md) |
| Painel Streamlit | código em [`app/`](app/) com `requirements.txt`; link: `<a preencher no deploy>` |
| Apresentação de 15 minutos | a fazer, depois da entrega do relatório |
| Código e scripts de ingestão, carga e benchmark | [`hdfs/`](hdfs/), [`spark/`](spark/), [`warehouse/`](warehouse/), [`supabase/`](supabase/), [`mongodb/`](mongodb/), [`benchmarks/`](benchmarks/) |
| Cluster | [`docker-compose.yml`](docker-compose.yml), [`docker/`](docker/) e [hdfs/README.md](hdfs/README.md) |
| Diagrama do modelo dimensional e dicionário da Gold | [diagrama](reports/figuras/modelo_dimensional.png) e [dicionário](reports/dicionario_gold.md) |
| DDL e consultas no Supabase | [`supabase/schema.sql`](supabase/schema.sql) e [`supabase/consultas.sql`](supabase/consultas.sql) |
| Pipelines no MongoDB Atlas | [`mongodb/pipelines.py`](mongodb/pipelines.py) |
| Credenciais de exemplo | [`.env.example`](.env.example) e [`.streamlit/secrets.toml.example`](.streamlit/secrets.toml.example), sem credenciais reais |
| Resultados dos testes de desempenho | [`benchmarks/resultados.csv`](benchmarks/resultados.csv) e [`benchmarks/plano_testes.md`](benchmarks/plano_testes.md) |
| Comparação dos modelos, recorte e validação | [`reports/comparacao_modelos.md`](reports/comparacao_modelos.md), [`reports/recorte.md`](reports/recorte.md) e [`reports/validacao_consultas.csv`](reports/validacao_consultas.csv) |
| Dados da Parte 1 | [ficha](reports/ficha_proposta.md), [fontes](reports/fontes.md), [dicionário de dados](reports/dicionario_dados.md), [metadados da coleta](reports/metadados_coleta.csv), [log de limpeza](reports/log_limpeza.csv) e [benchmark CSV × Parquet](reports/benchmark_csv_parquet.csv) |

## Fontes e licenças

TSE, [Portal de Dados Abertos](https://dadosabertos.tse.jus.br), conjuntos "Comparecimento e Abstenção" e "Perfil do Eleitorado" (CC-BY). IBGE, SIDRA (tabelas 6579, 4709 e 5938) e API de localidades. De-para de municípios TSE → IBGE: [betafcc/Municipios-Brasileiros-TSE](https://github.com/betafcc/Municipios-Brasileiros-TSE), com um par acrescentado no código (73709 → 5101837). Detalhes em [reports/fontes.md](reports/fontes.md).

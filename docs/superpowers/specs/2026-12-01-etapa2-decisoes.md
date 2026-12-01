# Etapa 2: decisões do grilling (2026-12-01)

Complementa o enunciado `Projeto - Descrição da Etapa 2.pdf` (raiz do repositório). Quando os dois divergem, vale este documento. O vocabulário está em `GLOSSARY.md` e as decisões caras de desfazer, em `docs/adr/`.

## Escopo

- Tudo o que o PDF pede, **menos a apresentação de 15 minutos**, que fica para depois.
- Base ampliada: TSE "perfil de comparecimento e abstenção" de **2012, 2014, 2016, 2018, 2020, 2022 e 2024**. Os ZIPs de 2012, 2014 e 2016 existem no mesmo padrão de URL (verificado). Se a Bronze somar **menos de 50 milhões** de linhas brutas, entra o **plano B**: acrescentar o perfil do eleitorado do TSE (`perfil_eleitorado`) como fonte complementar, sem consultar o usuário.
- O pipeline pandas da Parte 1 também roda nos anos novos e vira a **referência de validação** da Silver Spark (os totais precisam bater) e o baseline do benchmark. O notebook `etapa1.ipynb` recebe só uma revisão leve e continua cobrindo 2018–2024.

## Ambiente

- Docker Compose local (sem créditos de nuvem): HDFS (1 namenode e 2 datanodes, **replicação 2**), YARN (1 resourcemanager e 2 nodemanagers), Spark 3.5 em modo YARN, Spark History Server e um container **Jupyter** que funciona como cliente/driver, com o repositório montado.
- O Docker tem 10 GB de RAM e 6 CPUs (`.wslconfig`); o host tem 15 GB e cerca de 120 GB livres em disco.
- O catálogo é o metastore Hive embutido do Spark (Derby, num volume). O data warehouse fica na **Gold** (a recomendação do PDF), e a escolha é justificada no relatório.
- A Bronze no HDFS guarda os **CSVs exatamente como saem dos ZIPs**, em `/datalake/bronze/tse/ano=AAAA/`. Data de ingestão e arquivo de origem ficam num manifesto e entram como colunas na leitura.

## Modelo

- Grão da fato: **célula de perfil** (o grão da Silver): eleição/turno × município × zona × perfil.
- Dimensões: `dim_tempo`, `dim_local` (município, UF, região), `dim_faixa_etaria`, `dim_escolaridade` e `dim_perfil_demografico` (junk: gênero × estado civil). A zona é dimensão degenerada. População e PIB do IBGE ficam numa tabela anual por município.
- Três tabelas agregadas sobre a base completa: `agg_uf_eleicao_turno`, `agg_municipio_eleicao_turno` (com IBGE, abstenções por 100 mil habitantes e outlier_iqr) e `agg_perfil_eleicao`.
- Dez consultas analíticas C1–C10:
  1. taxa por eleição e turno, 2012–2024;
  2. geral × municipal ao longo do tempo;
  3. faixa etária e peso do voto facultativo;
  4. gradiente de escolaridade por eleição;
  5. ranking das UFs por eleição (janela);
  6. região × eleição (2020 destoa?);
  7. taxa por quintil de população e de PIB per capita;
  8. top 10 municípios por eleição;
  9. variação do 1º para o 2º turno;
  10. variação entre eleições do mesmo tipo por UF (LAG).

  C1–C6 também viram pipelines no Mongo; C7 usa `$lookup`.

## Camada de serviço

- Supabase `TrabalhoFinal-SP` (sa-east-1) no esquema `dw`; MongoDB Atlas Cluster0 M0 (sa-east-1) no banco `dw_abstencao`. Os usuários `etl_carga` (escrita) e `painel_leitura` (somente leitura) já existem nos dois. As credenciais estão em `.env` e `.streamlit/secrets.toml`, fora do Git. O teste de conexão é `scripts/testar_conexoes.py`.
- Recorte: **amostra estratificada** (ADR 0001), a mesma nos dois bancos, com fração definida medindo o tamanho real, abaixo de cerca de 400 MB por banco. Dimensões e agregadas vão completas.
- Mongo: coleção da fato com tudo embutido (`tempo`, `local`, `perfil` e as medidas). Os dados do IBGE ficam **referenciados** numa coleção `municipios`. Há uma coleção por tabela agregada e índices compostos `{tempo.ano, local.uf}` e `{tempo.ano, perfil.faixa}`.
- Carga no Supabase por COPY (psycopg); JDBC só no experimento E12. Carga no Mongo com `insert_many` em lotes.

## Benchmark

- Tecnologias: **pandas e DuckDB** (as da Parte 1) × **Spark local e Spark cluster** (Parte 2); nas consultas, Spark SQL × Supabase × MongoDB.
- Experimentos:
  - E1: Bronze→agregado em frações de 0,1 / 0,25 / 0,5 / 1,0
  - E2: schema explícito × inferência
  - E3: speedup com 1–4 executores
  - E4: CSV × Parquet snappy × zstd
  - E5: particionado × não particionado (pruning)
  - E6: Silver × Gold × agregadas
  - E7: broadcast × sort-merge join
  - E8: cache
  - E9: C1–C10 nas três tecnologias, com latência de rede
  - E10: tempo do servidor
  - E11: com e sem índices
  - E12: carga (COPY × JDBC; tamanhos de lote no Mongo)
- Protocolo do PDF: ≥ 5 repetições, mediana e desvio, a primeira execução tratada como fria, limite de 30 minutos, falha registrada como resultado, tudo em `benchmarks/resultados.csv`.

## Painel

- `app/streamlit_app.py` publicado no **Streamlit Community Cloud** (a conta do usuário já está ligada ao GitHub; o repositório é público). O Ngrok fica só como alternativa para a demonstração.
- Filtros aplicados na consulta: intervalo de eleições, turno, região/UF e faixa etária ou escolaridade.
- Três abas: Visão geral (`st.metric`), Análises (mapa) e Desempenho.

## Visualizações analíticas (6)

1. Série 2012–2024 geral × municipal
2. Coroplético interativo por eleição
3. Mapa de calor faixa × eleição
4. Escolaridade × eleição
5. Dispersão da taxa × PIB per capita e população, 2012 × 2024
6. Ranking e média móvel das UFs (bump chart)

## Entregáveis

Os notebooks `01_ingestao`…`06_visualizacoes` rodam de ponta a ponta. O relatório integrado das Partes 1 e 2 tem até 20 páginas, no mesmo formato da Parte 1 (md → docx/pdf, prosa revisada com `humanizer`). O README cobre do download até o painel.

## Processo

- O trabalho fica na branch `etapa2`, com commit e push por tarefa. **Só se chama o usuário na hora do merge na `main`**, que é também quando ele faz o deploy no Streamlit Cloud e cola os secrets.

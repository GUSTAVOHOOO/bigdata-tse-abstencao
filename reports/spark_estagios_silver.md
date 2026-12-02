# Estágios e Shuffles da Camada Silver (`silver-tse-pyspark`)

- **Application ID (YARN / Spark History Server):** `application_1796167254931_0002`
- **Duração total:** `804,306 s` (~`13,4 min`)
- **Nota sobre o plano físico:** o arquivo `reports/spark_explain_silver.txt` contém o plano AQE inicial (`isFinalPlan=false`) capturado antes da execução; o plano final adaptado em tempo de execução está disponível no Spark History Server (`http://127.0.0.1:18080`, aplicação `application_1796167254931_0002`).

## Resumo dos estágios e shuffles

1. **Estágios 0–5 e 7** (`1` a `5` tasks cada): leitura dos Parquets pequenos do IBGE (`depara_tse_ibge`, `populacao_municipios`, `pib_municipios`) e preparação dos três `BroadcastExchange` para os `BroadcastHashJoin`, sem shuffle distribuído.
2. **Estágio 6** (`127` tasks, `executorRunTime = 1.202.296 ms`): leitura dos 7 anos de CSVs da Bronze (`48.728.368` linhas, `13.535.746.922` bytes ≈ 13,54 GB), padronização, sentinelas, tipagem e agregação parcial (`HashAggregate`); gera o **1º shuffle** para a agregação final pela chave completa: `3.708.035.348` bytes (~3,71 GB) e `43.591.940` registros.
3. **Estágio 9** (`67` tasks coalescidas pela AQE, `executorRunTime = 464.032 ms`; estágio 8 marcado `SKIPPED` pela AQE): lê o 1º shuffle, conclui o `HashAggregate` (`43.404.730` registros), executa o Spark SQL (`tipo_eleicao`, `data_turno`, `mes_ano`) e gera o **2º shuffle** por `(ano, cd_municipio)` para a função de janela: `3.989.506.584` bytes (~3,99 GB) e `43.404.730` registros.
4. **Estágio 12** (`73` tasks via AQE, `executorRunTime = 527.591 ms`; estágios 10 e 11 `SKIPPED` pela AQE): lê o 2º shuffle, ordena e aplica a `Window` (`tem_2o_turno`), calcula as demais derivações, realiza os 3 `BroadcastHashJoin` com o IBGE em memória e gera o **3º shuffle** (`repartition("ano", "sg_uf")`): `4.648.452.112` bytes (~4,65 GB) e `43.404.730` registros.
5. **Estágio 16** (`76` tasks via AQE, `executorRunTime = 619.798 ms`; estágios 13–15 `SKIPPED` pela AQE): lê o 3º shuffle (`43.404.730` registros) e grava a camada Silver em Parquet (`zstd`) particionada por `(ano, sg_uf)` no HDFS (`outputRecords = 43.404.730`, `outputBytes = 396.872.236` bytes ≈ 396,9 MB).
6. **Estágios 17–25**: gravação de `_SUCCESS`/metadados e agregação final por ano exibida no log (`spark/silver.py`).

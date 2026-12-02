# Dicionário da camada Gold: esquema estrela da abstenção eleitoral

Este dicionário descreve as dez tabelas do banco `dw` do catálogo Spark (Parquet com compressão zstd em `hdfs:///datalake/gold/<tabela>`). O código que as constrói é `warehouse/gold.py`, o diagrama está em `reports/figuras/modelo_dimensional.png` e o modelo em `warehouse/modelo.dbml`. As consultas C1 a C10 ficam em `warehouse/consultas.sql`.

## Processo de negócio e grão

O processo de negócio é o comparecimento e a abstenção do eleitorado nas eleições brasileiras de 2012 a 2024, medido pela Justiça Eleitoral. Cada linha da fato é uma célula de perfil: eleição e turno × município × zona eleitoral × perfil do eleitor (faixa etária, escolaridade, gênero e estado civil). Não há eleitores individuais. A fato tem o mesmo grão e o mesmo número de linhas da Silver.

A zona eleitoral é uma dimensão degenerada: `nr_zona` fica na própria fato, porque não tem atributos além do número.

## Regras de leitura

- A taxa de abstenção é Σ`qt_abstencao` / Σ`qt_aptos`, sempre dentro de um turno. Os aptos do 1º turno se repetem no 2º, então somar turnos dobraria o denominador. Nenhuma consulta soma turnos, e nenhuma tira média de taxas: a taxa de um grupo é a razão das somas das suas células.
- Todas as somas são `bigint`, para não estourar o limite de 32 bits nas somas entre eleições (só os aptos de uma eleição já passam de 138 milhões).
- Toda dimensão tem a linha `sk = 0` com o rótulo `NÃO INFORMADO`. Ela recebe só as chaves naturais nulas. Uma chave natural que existe tem membro próprio, mesmo sem outros atributos: o município do exterior, por exemplo, tem código TSE e não tem código IBGE, e fica em `dim_local` com `cd_municipio_ibge` nulo.
- A fato nunca perde linhas e nenhuma chave estrangeira é nula (a Gold troca a nula por `0`).
- As chaves substitutas (`sk_*`) vêm de `row_number()` ordenado pela chave natural, a partir de 1, então a numeração é a mesma a cada execução.
- As consultas C1 a C10 deixam de fora o exterior (UF `ZZ`), como a Parte 1 do projeto, e o membro `sk_local = 0` de `dim_local` (o cabeçalho de `warehouse/consultas.sql` registra a regra). As agregadas guardam o exterior numa linha própria, marcada em `exterior`.

## Tipos de medida

| Tipo | Como somar | Exemplos |
|---|---|---|
| Aditiva | Soma em qualquer dimensão (dentro de um turno) | `qt_aptos`, `qt_comparecimento`, `qt_abstencao`, `qt_comparec_facultativo`, `qt_abst_facultativo` |
| Não aditiva | Nunca soma nem tira média; recalcula-se da razão das somas ou do atributo | `taxa_abstencao`, `pib_per_capita`, `abstencoes_por_100k_hab` |
| Semiaditiva | Soma entre municípios, mas não entre anos | `populacao`, `pib_mil_reais` |

`qt_aptos` merece uma ressalva: é aditiva entre municípios, zonas e perfis, mas não entre turnos, porque o mesmo eleitorado conta nos dois turnos.

## Dimensões

### `dim_tempo`: eleição e turno

Grão: uma linha por eleição e turno. Chave natural: (`ano`, `nr_turno`).

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_tempo` | int | Chave substituta. 0 = não informado. |
| `ano` | smallint | Ano da eleição (2012, 2014, 2016, 2018, 2020, 2022 ou 2024). |
| `nr_turno` | tinyint | Turno: 1 ou 2. |
| `data_turno` | date | Data oficial de votação do turno. Em 2020 o 1º turno foi em 15 de novembro, adiado pela pandemia. |
| `mes_ano` | string | Mês da votação no formato `AAAA-MM`. |
| `tipo_eleicao` | string | `geral` (presidente, governadores, Congresso) ou `municipal` (prefeitos e vereadores). |

### `dim_local`: município, UF e região

Grão: um município (ou país, no exterior) dentro de uma UF. Chave natural: (`cd_municipio_tse`, `sg_uf`). Quando um município muda de nome ou de código entre eleições, vale o dado do ano mais recente.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_local` | int | Chave substituta. 0 = não informado. |
| `cd_municipio_tse` | string | Código TSE do município, com 5 caracteres. Não é o código do IBGE. |
| `cd_municipio_ibge` | string | Código IBGE de 7 dígitos. Nulo no exterior e nos municípios sem correspondência. |
| `nm_municipio` | string | Nome do município. Repete-se entre UFs; use o código. |
| `sg_uf` | string | Sigla da UF. `ZZ` é o exterior. |
| `nm_regiao` | string | Região do país. O exterior fica com `Exterior`. |
| `exterior` | boolean | Verdadeiro para o eleitorado no exterior (UF `ZZ`). |

### `dim_faixa_etaria`

Grão: uma faixa etária do TSE. Chave natural: `cd_faixa_etaria`.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_faixa_etaria` | int | Chave substituta. 0 = não informado (inclui a faixa inválida do TSE). |
| `cd_faixa_etaria` | smallint | Código do TSE: idade inicial e final com dois dígitos cada (4044 = 40 a 44 anos). |
| `ds_faixa_etaria` | string | Rótulo do TSE (por exemplo, `40 a 44 anos`). |
| `faixa_etaria_agrupada` | string | Sete grupos: 16–17, 18–24, 25–34, 35–44, 45–59, 60–69 e 70+. Faixas sem grupo definido ficam como `NÃO INFORMADO`. |
| `grupo_idade` | string | Três grupos ligados ao voto facultativo: 16–17, 18–69 e 70+. |

### `dim_escolaridade`

Grão: um grau de escolaridade. Chave natural: `cd_grau_escolaridade`.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_escolaridade` | int | Chave substituta. 0 = não informado. |
| `cd_grau_escolaridade` | tinyint | Código do TSE (1 = analfabeto até 8 = superior completo). |
| `ds_grau_escolaridade` | string | Rótulo em maiúsculas, como `ENSINO MÉDIO COMPLETO`. |

### `dim_perfil_demografico`: gênero × estado civil

Dimensão "lixo" (*junk*): reúne dois atributos pequenos num só par. Grão: um par (`cd_genero`, `cd_estado_civil`). Só o par com os dois códigos nulos vai para `sk = 0`; um par com um dos lados nulo tem membro próprio.

| Coluna | Tipo | Descrição |
|---|---|---|
| `sk_perfil` | int | Chave substituta. 0 = não informado. |
| `cd_genero` | tinyint | Código do gênero (2 = masculino, 4 = feminino). |
| `ds_genero` | string | `MASCULINO`, `FEMININO` ou `NÃO INFORMADO`. |
| `cd_estado_civil` | tinyint | Código do estado civil. |
| `ds_estado_civil` | string | `SOLTEIRO`, `CASADO`, `VIÚVO`, `SEPARADO JUDICIALMENTE`, `DIVORCIADO` ou `NÃO INFORMADO`. |

## Tabela anual do IBGE

### `ibge_municipio_ano`: população e PIB

Grão: um município com código IBGE num ano de eleição (sem o exterior). Chave: (`sk_local`, `ano`). A consulta C7 forma os quintis de população e de PIB per capita com `NTILE(5)` sobre esta tabela.

| Coluna | Tipo | Medida | Descrição |
|---|---|---|---|
| `sk_local` | int | chave | Município em `dim_local`. |
| `ano` | smallint | chave | Ano da eleição, que casa com `dim_tempo.ano`. |
| `populacao` | int | semiaditiva | População do município no ano. Soma entre municípios, não entre anos. Nula quando o IBGE não publica o ano. |
| `fonte_populacao` | string | descritiva | Origem do número (censo ou estimativa). |
| `pib_mil_reais` | bigint | semiaditiva | PIB em mil reais, do ano de referência do PIB. Soma entre municípios, não entre anos. |
| `ano_pib` | smallint | descritiva | Ano a que o PIB se refere (o último publicado até a eleição). |
| `pib_per_capita` | double | não aditiva | PIB per capita em reais. Nunca se soma nem se tira média sem ponderar pela população. |

## Fato

### `fato_comparecimento`

Grão: célula de perfil (eleição/turno × município × zona × perfil). Particionada por `ano`. A coluna `ano` é a última e é redundante com `dim_tempo`: serve para o Spark ler só as pastas dos anos pedidos.

| Coluna | Tipo | Medida | Descrição |
|---|---|---|---|
| `sk_tempo` | int | chave | Eleição e turno (`dim_tempo`). |
| `sk_local` | int | chave | Município (`dim_local`). |
| `sk_faixa_etaria` | int | chave | Faixa etária (`dim_faixa_etaria`). |
| `sk_escolaridade` | int | chave | Escolaridade (`dim_escolaridade`). |
| `sk_perfil` | int | chave | Gênero e estado civil (`dim_perfil_demografico`). |
| `nr_zona` | smallint | degenerada | Número da zona eleitoral. |
| `qt_aptos` | int | aditiva (não entre turnos) | Eleitores aptos a votar na célula. |
| `qt_comparecimento` | int | aditiva | Eleitores que compareceram. |
| `qt_abstencao` | int | aditiva | Eleitores que se abstiveram. |
| `qt_comparec_facultativo` | int | aditiva | Comparecimento de eleitores com voto facultativo. |
| `qt_abst_facultativo` | int | aditiva | Abstenção de eleitores com voto facultativo. |
| `voto_facultativo` | boolean | atributo | Vale `idade facultativa OU analfabeto` (idade de 16 e 17 anos ou de 70 anos ou mais; escolaridade analfabeto), com lógica de três valores. É verdadeiro quando um dos lados conhecidos é verdadeiro, mesmo que o outro seja desconhecido. É falso quando os dois lados são conhecidos e falsos. É nulo quando nenhum lado é verdadeiro e ao menos um é desconhecido (faixa etária ou escolaridade nula). |
| `tem_2o_turno` | boolean | atributo | O município teve 2º turno naquele ano. |
| `inconsistente` | boolean | atributo | Verdadeiro quando `qt_aptos` difere de `qt_comparecimento + qt_abstencao`. |
| `perfil_implausivel` | boolean | atributo | Verdadeiro para eleitor de 16 ou 17 anos com ensino superior completo. |
| `ano` | smallint | partição | Ano da eleição. |

## Agregadas

Calculadas sobre a base completa a partir da fato gravada, então o total delas é igual ao da fato em cada ano e turno. Todas têm `qt_aptos`, `qt_comparecimento`, `qt_abstencao` (somas em `bigint`) e `taxa_abstencao` = `qt_abstencao / qt_aptos` (não aditiva; nula quando não há aptos).

### `agg_uf_eleicao_turno`

Grão: eleição × turno × UF (o exterior entra como `ZZ`).

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano`, `nr_turno`, `tipo_eleicao` | smallint, tinyint, string | Eleição e turno. |
| `sg_uf`, `nm_regiao`, `exterior` | string, string, boolean | UF, região e marca do exterior. |
| `qt_aptos`, `qt_comparecimento`, `qt_abstencao` | bigint | Somas aditivas. |
| `taxa_abstencao` | double | Razão das somas, dentro do turno. |

### `agg_municipio_eleicao_turno`

Grão: eleição × turno × município. Traz o IBGE e o sinal de município atípico.

| Coluna | Tipo | Medida | Descrição |
|---|---|---|---|
| `ano`, `nr_turno`, `tipo_eleicao` | smallint, tinyint, string | | Eleição e turno. |
| `sg_uf`, `cd_municipio_tse`, `cd_municipio_ibge`, `nm_municipio`, `nm_regiao`, `exterior` | string e boolean | | Identificação do município. |
| `populacao` | int | semiaditiva | População do município no ano. |
| `fonte_populacao` | string | | Origem do número de população. |
| `pib_per_capita` | double | não aditiva | PIB per capita do município. |
| `qt_aptos`, `qt_comparecimento`, `qt_abstencao` | bigint | aditivas | Somas do município no turno. |
| `taxa_abstencao` | double | não aditiva | Razão das somas. |
| `abstencoes_por_100k_hab` | double | não aditiva | `qt_abstencao / populacao × 100.000`. Nula quando a população é nula ou não passa de zero. |
| `outlier_iqr` | boolean | atributo | Verdadeiro quando a taxa cai fora de [Q1 − 1,5·IQR; Q3 + 1,5·IQR]. Os quartis vêm dos municípios não exteriores com taxa definida, em cada (ano, turno), pelo método linear. Nulo no exterior e quando a taxa é nula. |

### `agg_perfil_eleicao`

Grão: eleição × turno × faixa etária agrupada × grupo de idade × escolaridade × gênero × exterior. Rótulos desconhecidos aparecem como `NÃO INFORMADO`.

| Coluna | Tipo | Descrição |
|---|---|---|
| `ano`, `nr_turno`, `tipo_eleicao` | smallint, tinyint, string | Eleição e turno. |
| `faixa_etaria_agrupada`, `grupo_idade` | string | Faixa etária e grupo de idade. |
| `ds_grau_escolaridade`, `ds_genero` | string | Escolaridade e gênero. |
| `exterior` | boolean | Eleitorado no exterior. |
| `qt_aptos`, `qt_comparecimento`, `qt_abstencao` | bigint | Somas aditivas. |
| `taxa_abstencao` | double | Razão das somas, dentro do turno. |

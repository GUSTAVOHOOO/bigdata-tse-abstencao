# Recorte da camada de serviço por amostra estratificada

Os planos gratuitos limitam o banco a 500 MB no Supabase e a 512 MB (dados mais índices) no MongoDB Atlas M0, com meta de cerca de 400 MB em cada um. A fato completa (de 50 a 54 milhões de células de perfil, 2012–2024) não cabe. Uma única eleição já tem perto de 10 milhões de células, e um documento desnormalizado ocupa várias vezes o espaço de uma linha relacional. Por isso, nenhum recorte só por tempo ou só por região cabe sem deixar o painel sem série histórica ou sem mapa.

A decisão: carregar nos dois bancos a **mesma amostra estratificada** da fato, com estratos eleição × turno × UF, fração fixa e semente fixa. A fração exata é definida depois de medir o tamanho real de uma linha no Postgres e de um documento no Mongo, de modo que o banco mais restrito fique abaixo de cerca de 400 MB. As dimensões e as tabelas agregadas, calculadas sobre a base completa, vão inteiras para os dois bancos. Os indicadores "oficiais" do painel (mapa, `st.metric`, séries) vêm das agregadas. A fato amostrada atende os filtros finos, a validação cruzada entre bancos e os benchmarks E9–E11.

## Alternativas consideradas

- **Recorte geográfico** (uma ou duas UFs com a série inteira): perde o mapa nacional e a comparação entre UFs, que estão no centro das perguntas 4 e 5.
- **Recorte temporal** (a eleição mais recente): nem 2024 sozinha cabe. Além disso, perde a série 2012–2024, que justifica a base ampliada.

## Consequências

- As taxas calculadas sobre a fato amostrada são estimativas. Elas batem entre o Supabase e o Mongo (mesma amostra), mas não batem exatamente com a Gold completa. O relatório (seção 6 e Limitações) precisa dizer isso, com a fração usada e o erro observado contra as agregadas.
- Na validação, Spark SQL × Supabase × Mongo é feita sobre a mesma amostra, aplicada também no Spark.

## Fração escolhida

A fração é 0,035: o recorte tem 1.519.512 das 43.404.730 células da fato (3,5008%), sorteadas com a semente 42. O sorteio mantém a linha quando `pmod(xxhash64(42, sk_tempo, sk_local, nr_zona, sk_faixa_etaria, sk_escolaridade, sk_perfil), 1.000.000) < fração × 1.000.000`. Os 355 estratos eleição × turno × UF ficaram com frações entre 0,0289 e 0,0401 (mediana 0,0350), e nenhum ficou vazio.

A regra foi escolher a maior fração, arredondada para baixo a um múltiplo de 0,005, que deixa os dois bancos abaixo de 380 MB com dimensões, IBGE, agregadas e índices. A conta usa o piloto de tamanho (`reports/recorte.md` tem o detalhe):

- Supabase: a `fato_recorte` ocupou 140,9 bytes por linha com todos os índices, e o resto do banco (11,1 MB já ocupados antes da carga, mais dimensões, IBGE e agregadas) ocupou 29,35 MB. A conta é (380 − 29,35) ÷ (140,9 × 43.404.730) = 0,0573, o que dá 0,055.
- MongoDB Atlas M0: um documento da fato ocupou 237,6 bytes entre dados e índices (`collStats` de uma coleção de rascunho com 10.000 documentos, índices construídos de forma compacta), e as quatro coleções auxiliares somam cerca de 15 MB. A conta é (380 − 15) ÷ (237,6 × 43.404.730) = 0,0354, o que dá 0,035.

O Mongo é o banco mais restrito, então vale 0,035. Na carga real, o Supabase ficou com 233,55 MB. A estimativa do Mongo é de 376 MB, com folga pequena; a Task 7 mede o tamanho real e, se passar de 400 MB, reduz a fração e recarrega os dois bancos. A Task 7 deve criar os índices do Mongo depois da inserção: com os índices criados antes, o piloto deu 317 bytes por documento, o que levaria o banco a cerca de 497 MB.

A semente e a chave do hash são fixas e usam as chaves substitutas, que a Gold gera por `row_number()` na ordem da chave natural. A mesma Silver dá o mesmo recorte. Se a Silver ganhar um município ou uma faixa nova, as chaves mudam e o recorte precisa ser refeito nos dois bancos.

Contra a Gold completa, a taxa de abstenção da amostra errou 0,150 ponto percentual em média nas 14 combinações de eleição e turno, e 0,616 no pior caso (2024, 2º turno). A C1 sobre o recorte deu o mesmo resultado no Spark e no Supabase.

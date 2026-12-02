# Glossário

Vocabulário do projeto de abstenção eleitoral (TSE + IBGE), Partes 1 e 2.

## Eleição
Um pleito nacional de um ano (2012, 2014, 2016, 2018, 2020, 2022, 2024). **Geral** nos anos 2014, 2018 e 2022 (presidente, governador, Congresso); **municipal** nos anos 2012, 2016, 2020 e 2024 (prefeito, vereador).
_Evitar_: "ano" quando o sentido é o pleito; um ano tem uma eleição, mas uma eleição tem até dois turnos.

## Turno
Uma das votações de uma eleição (1º ou 2º), cada uma com sua data oficial. O 2º turno acontece só nos locais onde houve disputa.

## Célula de perfil
A unidade de registro do TSE: a contagem de eleitores de um turno, num município e numa zona, com uma combinação de perfil (faixa etária, escolaridade, gênero, estado civil). Não corresponde a um eleitor individual. É o grão da tabela fato.
_Evitar_: "linha" no sentido de eleitor; "registro individual".

## Aptos, comparecimento, abstenção
Os aptos são os eleitores que podiam votar numa célula. O comparecimento é quem votou e a abstenção é quem não votou. Aptos = comparecimento + abstenção.

## Taxa de abstenção
Abstenção ÷ aptos, calculada **depois** de somar as células do recorte analisado. Não se calcula média de taxas.

## Voto facultativo
O eleitor que não é obrigado a votar: 16–17 anos, 70 anos ou mais, ou analfabeto. Fica indefinido quando a idade ou a escolaridade é desconhecida.

## Base ampliada
A série 2012–2024 usada na Parte 2, que precisa ter pelo menos 50 milhões de linhas brutas. A Parte 1 cobria apenas 2018–2024.

## Camada de serviço
As cópias da Gold publicadas nos bancos em nuvem (Supabase e MongoDB Atlas) para o painel consumir.

## Recorte
O subconjunto da tabela fato carregado na camada de serviço. É o mesmo nos dois bancos e fica dentro do limite de cerca de 400 MB por banco. As dimensões e as tabelas agregadas vão completas. É uma amostra estratificada por eleição × turno × UF (ver `docs/adr/0001`).

## Tabela agregada
Um resumo pré-calculado sobre a base **completa** (por UF, município ou perfil). É a fonte dos números oficiais do painel.

## Fonte complementar
Base oficial do TSE sobre o perfil do eleitorado incorporada à camada bruta para garantir o volume mínimo de 50 milhões de registros, sem alterar a tabela fato de comparecimento e abstenção.

## Bronze, Silver e Gold
As três camadas do data lake. A Bronze guarda os dados brutos como vieram da fonte. A Silver guarda os dados limpos, tipados e integrados, no grão da célula de perfil. A Gold guarda o modelo dimensional e as tabelas agregadas, prontas para consulta.

## Estrato
Grupo de células da mesma eleição, turno e UF. O recorte sorteia cada estrato com a mesma fração.

## Execução fria e execução quente
Nos testes de desempenho, a fria é a primeira execução de uma configuração, com planos e caches ainda vazios, e é analisada à parte. As quentes são as cinco seguintes e entram na mediana e no desvio-padrão.

## Tempo do servidor
O tempo que o banco gasta processando uma consulta, sem a rede. Fica separado do tempo medido no cliente.

## Speedup
O tempo com um executor dividido pelo tempo com n executores. A eficiência é o speedup dividido por n.

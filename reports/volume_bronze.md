# Volume da Camada Bronze e Decisão do Plano B

## Por que o plano B foi acionado

A série completa de comparecimento e abstenção do TSE (`tse_comparecimento`, eleições de 2012 a 2024) somou **48.728.368 células brutas** (188 arquivos CSV por UF, 13,53 GB), ficando **1.271.632 linhas abaixo** do piso de 50 milhões de registros exigido para a base ampliada da Parte 2.

## Fonte complementar e ano escolhido

Foi acionado o plano B com a fonte oficial complementar **perfil do eleitorado** do TSE (`perfil_eleitorado`), ingerida em `/datalake/bronze/tse_eleitorado/ano=AAAA/` com o mesmo formato de manifesto (`_manifesto.json`).

- **Ano escolhido:** apenas **2024** (eleição mais recente da série).
- **Motivo:** um único ano acrescenta **8.940.315 linhas** (26 arquivos CSV por UF, 1,79 GB), elevando o total bruto do TSE para **57.668.683 linhas** — folga de **7.668.683 linhas (+15,3%)** acima dos 50 milhões, com o menor acréscimo possível de volume e sem baixar anos extras desnecessários.
- **Impacto na tabela fato:** nenhum. A base `perfil_eleitorado` entra no projeto apenas como fonte complementar na Bronze (com parser mínimo em `src/eleitorado.py`) e não altera a tabela fato de comparecimento e abstenção.

## Resumo do volume na Bronze (HDFS)

| Fonte | Período | Arquivos | Linhas brutas | Tamanho |
|---|---|---:|---:|---:|
| `tse_comparecimento` | 2012–2024 (7 eleições) | 188 | 48.728.368 | 12,60 GiB |
| `tse_eleitorado` (plano B) | 2024 | 26 | 8.940.315 | 1,67 GiB |
| **Total bruto TSE** | **2012–2024** | **214** | **57.668.683** | **14,27 GiB** |
| `ibge` (tabelas auxiliares) | 2012–2024 | 4 | 94.698 | 1,13 MiB |
| **Total geral Bronze** | **2012–2024** | **218** | **57.763.381** | **14,27 GiB** |

Ver detalhe por ano em `reports/volume_bronze.csv` e integridade dos blocos no HDFS (replicação média `2.0`, estado `HEALTHY`) em `hdfs/fsck_relatorio.txt`.

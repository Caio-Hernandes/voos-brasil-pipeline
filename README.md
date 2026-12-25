# Voos Brasil Pipeline

Pipeline com os voos registrados pela ANAC ([VRA](https://www.gov.br/anac/pt-br/acesso-a-informacao/dados-abertos/areas-de-atuacao/voos-e-operacoes-aereas/voo-regular-ativo-vra/62-voo-regular-ativo-vra)), para analisar atrasos e cancelamentos com Databricks, PySpark, dbt e Power BI.

![Dashboard de pontualidade dos voos](dashboard/dashboard.png)

O pipeline baixa e processa só os meses novos ou regravados pela ANAC, e confere os totais com os números oficiais.

| Etapa | O que faz |
|---|---|
| `ingestion/` | Baixa os CSVs que mudaram e valida tamanho e colunas |
| `silver/` | Limpa com PySpark e troca só esses meses na tabela Delta |
| `dbt/` | Monta o Star Schema e testa: `fato_voo`, `dim_data`, `dim_empresa` e `dim_aeroporto`. O `fato_voo_mensal` resume os voos para o Power BI |
| `dashboard/` | Relatório do Power BI (`voos.pbix`) e o tema de cores |

## O que os dados mostram

De 2019 a outubro de 2026, considerando atraso a chegada mais de 30 minutos depois do previsto:

- 7,7% dos voos atrasaram e 2,9% foram cancelados.
- O atraso cresce ao longo do dia: 3,7% nos voos das 5h e 10,7% nos das 19h.
- Dezembro é o pior mês (11,3%) e maio, o melhor (5,8%).
- Entre as três maiores, a Gol atrasa mais (7,7%), seguida de Azul (6,9%) e Latam (6,5%).
- 19% dos voos que saem mais de 30 minutos atrasados chegam dentro desse limite. Na Copa, são 69%.

## Limitações dos dados

- Junho e julho de 2014 estão vazios no site da ANAC.
- De outubro de 2015 a março de 2018, muitos voos realizados não têm horário real. Eles contam como pontuais, a interpretação que mais se aproxima dos percentuais oficiais. A média de minutos de atraso não é confiável nesse período.
- Os cancelamentos caem de 8,8% em 2017 para 1,6% em 2019. Pode ser mudança no registro, e não melhora real.

## Desempenho

5,1 GB de CSV viram uma tabela `fato_voo` de 116 MB, com 15,9 milhões de voos.

**Particionar compensa?** Mediana de 12 execuções por consulta, no SQL warehouse 2X-Small, sem cache de resultados:

| Consulta | Sem organização | Particionada por mês | Clustering por data |
|---|---|---|---|
| Um mês | 202 ms | 134 ms | 190 ms |
| Uma rota, todo o histórico | 226 ms | 208 ms | 208 ms |
| Todo o histórico | 269 ms | 222 ms | 250 ms |
| Criar a tabela | 3,5 s | 8,8 s | 6,9 s |

Particionar foi mais rápido, mas por no máximo 68 ms, e criou 200 arquivos no lugar de 3. A tabela ficou sem organização.

**Este volume precisa de Spark?** Não. A mesma transformação, dos CSVs ao `fato_voo`, em três execuções:

| | Onde | Tempo |
|---|---|---|
| Spark | Databricks Free Edition, serverless | 32 a 52 s |
| DuckDB 2.0.1 | PC com Ryzen 5 5500 e 32 GB, arquivos no disco local | 23 a 26 s |

As máquinas são diferentes, então os tempos não comparam as ferramentas; só mostram que um PC comum dá conta. As contagens de voos foram idênticas nos dois. O Databricks foi escolhido para usar Spark e Delta e por já incluir armazenamento e Jobs.

Os scripts estão em `benchmarks/`. No fim, apague as cópias com `drop schema workspace.benchmark cascade`.

## Como rodar

Com a [CLI do Databricks](https://docs.databricks.com/aws/en/dev-tools/cli/install) conectada a um workspace:

```
databricks bundle deploy
databricks bundle run voos
```

Depois de publicado, o Job roda toda segunda às 6h, tenta o download até três vezes e avisa por e-mail se falhar.

O `voos.pbix` abre com os dados já importados. Para atualizar, troque o endereço do SQL Warehouse em **Transformar dados → Configurações da fonte de dados**.

# Voos Brasil Pipeline

Pipeline com os voos registrados pela ANAC ([VRA](https://www.gov.br/anac/pt-br/acesso-a-informacao/dados-abertos/areas-de-atuacao/voos-e-operacoes-aereas/voo-regular-ativo-vra/62-voo-regular-ativo-vra)), para analisar atrasos e cancelamentos com Databricks, PySpark e dbt.

**Em construção.** O pipeline baixa e processa só os meses novos ou regravados pela ANAC, e confere os totais com os números oficiais.

| Etapa | O que faz |
|---|---|
| `ingestion/` | Baixa os CSVs que mudaram e valida tamanho e colunas |
| `silver/` | Limpa com PySpark e troca só esses meses na tabela Delta |
| `dbt/` | Monta o Star Schema e testa: `fato_voo`, `dim_data`, `dim_empresa` e `dim_aeroporto` |

## Como rodar

Com a [CLI do Databricks](https://docs.databricks.com/aws/en/dev-tools/cli/install) conectada a um workspace:

```
databricks bundle deploy
databricks bundle run voos
```

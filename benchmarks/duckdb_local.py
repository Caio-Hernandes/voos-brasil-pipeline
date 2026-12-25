"""Faz no DuckDB o mesmo que o pipeline: dos CSVs da ANAC até o fato_voo, em Parquet.

    pip install duckdb
    python benchmarks/duckdb_local.py PASTA_DOS_CSVS PASTA_DE_SAIDA
"""

import sys
import time
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).parent.parent / "ingestion"))
from baixar import COLUNAS

entrada, saida = Path(sys.argv[1]), Path(sys.argv[2])
saida.mkdir(parents=True, exist_ok=True)


def horario(coluna: str) -> str:
    return f"try_strptime(\"{coluna}\", '%d/%m/%Y %H:%M')"


banco = duckdb.connect()
inicio = time.perf_counter()

banco.sql(f"""
    copy (
        select
            replace(regexp_extract(filename, 'VRA_(\\d{{4}}_\\d{{2}})', 1), '_', '-') as mes_arquivo,
            trim("Sigla ICAO Empresa Aérea") as empresa_icao, trim("Empresa Aérea") as empresa,
            trim("Número Voo") as numero_voo, trim("Código DI") as codigo_di,
            trim("Código Tipo Linha") as tipo_linha,
            trim("Sigla ICAO Aeroporto Origem") as origem_icao,
            trim("Descrição Aeroporto Origem") as origem,
            trim("Sigla ICAO Aeroporto Destino") as destino_icao,
            trim("Descrição Aeroporto Destino") as destino,
            trim("Situação Voo") as situacao, trim("Justificativa") as justificativa,
            {horario("Partida Prevista")} as partida_prevista, {horario("Partida Real")} as partida_real,
            {horario("Chegada Prevista")} as chegada_prevista, {horario("Chegada Real")} as chegada_real,
            count(*) as copias
        from read_csv(
            '{(entrada / "VRA_*.csv").as_posix()}',
            delim = ';', header = true, all_varchar = true, filename = true, union_by_name = true
        )
        group by all
    ) to '{(saida / "voos.parquet").as_posix()}' (compression zstd)
""")
silver = time.perf_counter() - inicio

banco.sql(f"""
    copy (
        with voos as (
            select *,
                date_diff('minute', partida_prevista, partida_real) as atraso_partida_min,
                date_diff('minute', chegada_prevista, chegada_real) as atraso_chegada_min
            from '{(saida / "voos.parquet").as_posix()}'
            where codigo_di = '0' and tipo_linha in ('N', 'I', 'R', 'H', 'E')
              and partida_prevista is not null
        )
        select
            mes_arquivo, cast(partida_prevista as date) as data,
            empresa_icao, origem_icao, destino_icao, numero_voo, tipo_linha,
            hour(partida_prevista) as hora_partida_prevista,
            case
                when situacao = 'CANCELADO' then 'Cancelado'
                when situacao = 'REALIZADO' and partida_real is null and chegada_real is null then 'Pontual'
                when atraso_partida_min is null or atraso_chegada_min is null then 'Sem informação'
                when atraso_partida_min > 30 and atraso_chegada_min > 30 then 'Atrasado'
                when atraso_partida_min > 30 then 'Recuperou o atraso'
                when atraso_chegada_min > 30 then 'Atrasou no caminho'
                else 'Pontual'
            end as situacao,
            atraso_partida_min, atraso_chegada_min, justificativa, copias
        from voos
    ) to '{(saida / "fato_voo.parquet").as_posix()}' (compression zstd)
""")
total = time.perf_counter() - inicio

print(f"CSV até voos: {silver:.1f} s | voos até fato: {total - silver:.1f} s | total: {total:.1f} s")
print(banco.sql(f"""
    select situacao, count(*) as voos from '{(saida / "fato_voo.parquet").as_posix()}'
    group by situacao order by voos desc
"""))

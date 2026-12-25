"""Compara três formas de guardar o fato_voo: sem organização, particionado e com clustering.

Cria as cópias no schema workspace.benchmark e mede três consultas em cada uma.
Roda no seu computador, com a CLI do Databricks conectada:

    pip install databricks-sdk databricks-sql-connector
    python benchmarks/organizacao.py
"""

import statistics
import time

from databricks import sql
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import QueryFilter

REPETICOES = 12
TABELAS = {
    "atual": "",
    "particionada": "partitioned by (mes_arquivo)",
    "clustering": "cluster by (data)",
}
ATRASO = """
    count(*) as voos,
    avg(case when situacao in ('Atrasado', 'Atrasou no caminho') then 1 else 0 end) as atraso
"""
CONSULTAS = {
    "um mês": f"""
        select empresa_icao, {ATRASO} from {{tabela}}
        where mes_arquivo = '2019-07' and situacao <> 'Cancelado' group by empresa_icao
    """,
    "uma rota": f"""
        select mes_arquivo, {ATRASO} from {{tabela}}
        where origem_icao = 'SBSP' and destino_icao = 'SBRJ' and situacao <> 'Cancelado'
        group by mes_arquivo
    """,
    "tudo": f"""
        select year(data) as ano, {ATRASO} from {{tabela}}
        where situacao <> 'Cancelado' group by year(data)
    """,
}


def main() -> None:
    cliente = WorkspaceClient()
    warehouse = next(iter(cliente.warehouses.list()))
    with sql.connect(
        server_hostname=cliente.config.host.removeprefix("https://"),
        http_path=f"/sql/1.0/warehouses/{warehouse.id}",
        credentials_provider=lambda: cliente.config.authenticate,
        # Sem isto, a segunda execução só devolveria o resultado guardado.
        session_configuration={"use_cached_result": "false"},
    ) as conexao, conexao.cursor() as cursor:
        cursor.execute("create schema if not exists workspace.benchmark")

        print("tabela | criação (s) | arquivos | MB")
        for nome, organizacao in TABELAS.items():
            tabela = f"workspace.benchmark.fato_{nome}"
            inicio = time.perf_counter()
            cursor.execute(
                f"create or replace table {tabela} {organizacao} as select * from workspace.gold.fato_voo"
            )
            if nome == "clustering":
                cursor.execute(f"optimize {tabela}")
            segundos = time.perf_counter() - inicio
            cursor.execute(f"describe detail {tabela}")
            detalhe = cursor.fetchone().asDict()
            print(f"{nome} | {segundos:.1f} | {detalhe['numFiles']} | {detalhe['sizeInBytes'] / 1e6:.0f}")

        # A ordem das tabelas gira a cada rodada, para nenhuma ser sempre a primeira.
        execucoes = {}
        nomes = list(TABELAS)
        for rodada in range(REPETICOES):
            ordem = nomes[rodada % len(nomes):] + nomes[:rodada % len(nomes)]
            for consulta, texto in CONSULTAS.items():
                for nome in ordem:
                    cursor.execute(texto.format(tabela=f"workspace.benchmark.fato_{nome}"))
                    cursor.fetchall()
                    execucoes.setdefault((consulta, nome), []).append(cursor.query_id)

    time.sleep(10)  # as métricas demoram um pouco para aparecer no histórico
    print("\nconsulta | tabela | mediana (ms) | mín-máx (ms) | MB lidos (1ª vez) | arquivos lidos")
    for (consulta, nome), ids in execucoes.items():
        historico = cliente.query_history.list(
            filter_by=QueryFilter(statement_ids=ids), include_metrics=True
        ).res
        metricas = [q.metrics for q in sorted(historico, key=lambda q: q.query_start_time_ms)]
        tempos = [m.total_time_ms for m in metricas]
        print(
            f"{consulta} | {nome} | {statistics.median(tempos):.0f} | {min(tempos)}-{max(tempos)}"
            f" | {metricas[0].read_bytes / 1e6:.1f} | {metricas[0].read_files_count}"
        )


if __name__ == "__main__":
    main()

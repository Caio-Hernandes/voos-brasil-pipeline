"""Envia o spark_csv_ate_fato.py para o Databricks, sem criar um Job permanente.

Antes, publique o projeto com "databricks bundle deploy".

    pip install databricks-sdk
    python benchmarks/rodar_spark.py
"""

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.compute import Environment
from databricks.sdk.service.jobs import JobEnvironment, SparkPythonTask, SubmitTask

cliente = WorkspaceClient()
usuario = cliente.current_user.me().user_name
projeto = f"/Workspace/Users/{usuario}/.bundle/voos-brasil-pipeline/principal/files"

execucao = cliente.jobs.submit_and_wait(
    run_name="benchmark spark",
    environments=[JobEnvironment(environment_key="padrao", spec=Environment(environment_version="5"))],
    tasks=[
        SubmitTask(
            task_key="spark",
            environment_key="padrao",
            spark_python_task=SparkPythonTask(
                python_file=f"{projeto}/benchmarks/spark_csv_ate_fato.py",
                parameters=[projeto, "/Volumes/workspace/bronze/vra"],
            ),
        )
    ],
)
print(cliente.jobs.get_run_output(execucao.tasks[0].run_id).logs)

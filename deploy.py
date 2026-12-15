from pathlib import Path

from prefect import flow
from prefect.schedules import Cron

if __name__ == "__main__":
    raiz = str(Path(__file__).parent)
    flow.from_source(source=raiz, entrypoint="flows/coleta.py:coleta_climatica").deploy(
        name="coleta-diaria", work_pool_name="calango-agro",
        schedule=Cron("0 6 * * *", timezone="America/Sao_Paulo"), tags=["atividade03", "coleta"],
    )
    flow.from_source(source=raiz, entrypoint="flows/indenizacao.py:calcular_indenizacoes").deploy(
        name="indenizacao-por-automation", work_pool_name="calango-agro", tags=["atividade03", "indenizacao"],
    )
    print("Deployments registrados no pool calango-agro.")


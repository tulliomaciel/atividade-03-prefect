"""Cria idempotentemente a Automation coleta Completed -> indenização."""
import asyncio

from prefect.client.orchestration import get_client
from prefect.events.schemas.automations import AutomationCore, EventTrigger, Posture, RunDeployment


async def main() -> None:
    async with get_client() as client:
        coleta = await client.read_deployment_by_name("coleta-climatica-calango/coleta-diaria")
        indenizacao = await client.read_deployment_by_name("indenizacao-calango/indenizacao-por-automation")
        nome = "atividade03-coleta-concluida-dispara-indenizacao"
        for existente in await client.read_automations():
            if existente.name == nome:
                await client.delete_automation(existente.id)
        automation = AutomationCore(
            name=nome,
            enabled=True,
            trigger=EventTrigger(
                posture=Posture.Reactive,
                expect={"prefect.flow-run.Completed"},
                match_related={"prefect.resource.id": f"prefect.deployment.{coleta.id}"},
                threshold=1,
            ),
            actions=[RunDeployment(deployment_id=indenizacao.id)],
        )
        await client.create_automation(automation)
        print("Automation criada para o deployment de coleta correto.")


if __name__ == "__main__":
    asyncio.run(main())


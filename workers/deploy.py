"""Registra os dois deployments e a Automation que liga um ao outro.

Roda dentro da imagem do worker, para o caminho do código registrado
(/opt/prefect) ser o mesmo que os workers enxergam:

    docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py

Pode rodar de novo: os deployments são atualizados e a Automation é recriada.
"""

from datetime import timedelta
from pathlib import Path

from prefect import flow
from prefect.automations import (
    Automation,
    EventTrigger,
    Posture,
    ResourceSpecification,
    RunDeployment,
)
from prefect.client.orchestration import get_client
from prefect.schedules import Cron

from calango.config import FUSO

POOL = "calango-agro"
CODIGO = str(Path(__file__).parent)
AUTOMATION = "indenizacao-apos-coleta"

if __name__ == "__main__":
    id_coleta = flow.from_source(source=CODIGO, entrypoint="flows/coleta.py:coleta_climatica").deploy(
        name="coleta-diaria",
        work_pool_name=POOL,
        schedule=Cron("0 6 * * *", timezone=FUSO),
        tags=["calango-agro", "coleta"],
    )

    # Sem agendamento: quem dispara é a Automation.
    id_indenizacao = flow.from_source(source=CODIGO, entrypoint="flows/indenizacao.py:indenizacao").deploy(
        name="indenizacao-pos-coleta",
        work_pool_name=POOL,
        tags=["calango-agro", "indenizacao"],
    )

    with get_client(sync_client=True) as cliente:
        id_flow_coleta = cliente.read_deployment(id_coleta).flow_id

    try:
        Automation.read(name=AUTOMATION).delete()
    except Exception:
        pass  # primeira execução: ainda não existe

    Automation(
        name=AUTOMATION,
        description="Dispara a indenização quando a coleta-climatica termina como Completed.",
        trigger=EventTrigger(
            # Cada run do flow de coleta que entra em Completed dispara uma vez.
            # Failed ou Crashed não disparam nada.
            match=ResourceSpecification({"prefect.resource.id": "prefect.flow-run.*"}),
            match_related=ResourceSpecification({
                "prefect.resource.role": "flow",
                "prefect.resource.id": [f"prefect.flow.{id_flow_coleta}"],
            }),
            for_each={"prefect.resource.id"},
            expect={"prefect.flow-run.Completed"},
            posture=Posture.Reactive,
            threshold=1,
            within=timedelta(0),
        ),
        actions=[RunDeployment(source="selected", deployment_id=id_indenizacao, parameters={})],
    ).create()

    print("Deployments: coleta-climatica/coleta-diaria (06:00, America/Sao_Paulo) "
          "e indenizacao/indenizacao-pos-coleta")
    print(f"Automation: {AUTOMATION}")
    print("UI: http://localhost:4200")

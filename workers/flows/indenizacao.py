"""Flow de indenização: disparado pela Automation quando a coleta termina bem."""

from datetime import date

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact
from prefect.runtime import flow_run
from prefect.variables import Variable

from calango import banco, carteira, regras
from calango.config import CARTEIRA_CSV, VARIAVEL_DATA_REFERENCIA


@task(name="ler-carteira")
def ler_carteira() -> list[dict]:
    return carteira.ler(CARTEIRA_CSV)


@task(name="ler-coleta-do-dia", retries=3, retry_delay_seconds=5)
def ler_coleta(data_referencia: date) -> tuple[str | None, dict[str, dict]]:
    return banco.ler_ultima_coleta_ok(data_referencia)


@task(name="decidir-apolices")
def decidir(apolices: list[dict], coleta: dict[str, dict]) -> list[dict]:
    return [regras.decidir_apolice(a, coleta.get(carteira.chave(a))) for a in apolices]


@task(name="gravar-decisoes", retries=3, retry_delay_seconds=5)
def gravar_decisoes(data_referencia: date, decisoes: list[dict], coleta_id: str) -> None:
    banco.gravar_decisoes(data_referencia, decisoes, coleta_id, flow_run.id)


def _brl(valor: float) -> str:
    return f"R$ {valor:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")


@flow(name="indenizacao", log_prints=True)
def indenizacao(data_referencia: str | None = None) -> dict:
    """Sem parâmetro, usa a data da última coleta bem-sucedida (Variable do Prefect).
    Com parâmetro (AAAA-MM-DD), reprocessa um dia já coletado."""
    logger = get_run_logger()
    if data_referencia is None:
        data_referencia = Variable.get(VARIAVEL_DATA_REFERENCIA)
        if data_referencia is None:
            raise ValueError(f"Variable {VARIAVEL_DATA_REFERENCIA} não existe: nenhuma coleta terminou ainda")
    dia = date.fromisoformat(data_referencia)

    apolices = ler_carteira()
    coleta_id, coleta = ler_coleta(dia)
    if coleta_id is None:
        raise ValueError(f"Não há coleta bem-sucedida gravada para {dia}")

    decisoes = decidir(apolices, coleta)
    gravar_decisoes(dia, decisoes, coleta_id)

    indenizacoes = [d for d in decisoes if d["decisao"] == "indenizacao"]
    alertas = [d for d in decisoes if d["decisao"] == "alerta"]
    conferencia = [d for d in decisoes if d["decisao"] == "conferencia_manual"]
    total = sum(d["valor_indenizacao"] for d in indenizacoes)

    logger.info("Data de referência %s: %d apólices avaliadas com a coleta %s", dia, len(decisoes), coleta_id)
    for d in indenizacoes:
        logger.info("INDENIZAÇÃO %s (%s/%s, %s): %s — %s", d["apolice"], d["municipio"], d["uf"],
                    d["cultura"], _brl(d["valor_indenizacao"]), d["motivo"])
    for d in alertas:
        logger.info("ALERTA %s (%s/%s, %s): %s", d["apolice"], d["municipio"], d["uf"], d["cultura"], d["motivo"])
    for d in conferencia:
        logger.warning("CONFERÊNCIA MANUAL %s (%s/%s): %s", d["apolice"], d["municipio"], d["uf"], d["motivo"])
    logger.info("Resumo: %d indenizações (%s), %d alertas, %d para conferência manual",
                len(indenizacoes), _brl(total), len(alertas), len(conferencia))

    linhas = [f"| {d['apolice']} | {d['municipio']}/{d['uf']} | {d['decisao']} | "
              f"{_brl(d['valor_indenizacao'])} | {d['motivo']} |"
              for d in decisoes if d["decisao"] != "sem_gatilho"]
    create_markdown_artifact(
        key=f"indenizacao-{dia.isoformat()}",
        description=f"Decisões de {dia.isoformat()}",
        markdown=(
            f"# Indenizações de {dia.strftime('%d/%m/%Y')}\n\n"
            f"{len(indenizacoes)} indenizações ({_brl(total)}), {len(alertas)} alertas, "
            f"{len(conferencia)} para conferência manual.\n\n"
            "| Apólice | Município | Decisão | Valor | Motivo |\n|---|---|---|---|---|\n"
            + ("\n".join(linhas) or "| — | — | — | — | — |")
        ),
    )

    return {
        "data_referencia": dia.isoformat(),
        "indenizacoes": len(indenizacoes),
        "valor_total": round(total, 2),
        "alertas": len(alertas),
        "conferencia_manual": len(conferencia),
    }

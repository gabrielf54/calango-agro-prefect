"""Flow de coleta: clima de cada município da carteira, nas duas fontes."""

from datetime import date

from prefect import flow, get_run_logger, task, unmapped
from prefect.blocks.system import Secret
from prefect.runtime import flow_run
from prefect.variables import Variable

from calango import banco, carteira, fontes, regras
from calango.config import (
    CARTEIRA_CSV,
    PROPORCAO_MAXIMA_FALHAS,
    SECRET_OPENWEATHER,
    VARIAVEL_DATA_REFERENCIA,
    hoje,
)


class ColetaComFalha(Exception):
    """Falhas demais para ser problema pontual de um município."""


@task(name="ler-carteira")
def ler_carteira() -> list[dict]:
    return carteira.ler(CARTEIRA_CSV)


@task(name="capturar-open-meteo", task_run_name="open-meteo {municipio[municipio]}",
      retries=2, retry_delay_seconds=10)
def capturar_open_meteo(municipio: dict, data_referencia: date) -> dict:
    return fontes.open_meteo(municipio["latitude"], municipio["longitude"], data_referencia)


@task(name="capturar-openweather", task_run_name="openweather {municipio[municipio]}",
      retries=2, retry_delay_seconds=10)
def capturar_openweather(municipio: dict) -> float:
    # A chave sai do Secret Block aqui dentro: não vira parâmetro de task.
    chave_api = Secret.load(SECRET_OPENWEATHER).get()
    return fontes.openweather(municipio["latitude"], municipio["longitude"], chave_api)


@task(name="gravar-coleta", retries=3, retry_delay_seconds=5)
def gravar_coleta(data_referencia: date, registros: list[dict], situacao: str) -> None:
    banco.gravar_coleta(data_referencia, registros, situacao, flow_run.id)


def _resultado(futuro):
    """(valor, None) se a task terminou bem; (None, mensagem) se falhou."""
    if futuro.state.is_completed():
        return futuro.result(), None
    erro = futuro.result(raise_on_failure=False)
    return None, str(erro) if isinstance(erro, Exception) else futuro.state.message


@flow(name="coleta-climatica", log_prints=True)
def coleta_climatica() -> dict:
    logger = get_run_logger()
    data_referencia = hoje()

    apolices = ler_carteira()
    municipios = carteira.municipios(apolices)
    logger.info("Data de referência %s: %d apólices em %d municípios",
                data_referencia, len(apolices), len(municipios))

    # Uma task por município e por fonte, em paralelo (fan-out pelo .map()).
    futuros_om = capturar_open_meteo.map(municipios, unmapped(data_referencia))
    futuros_owm = capturar_openweather.map(municipios)
    futuros_om.wait()
    futuros_owm.wait()

    registros = []
    for municipio, f_om, f_owm in zip(municipios, futuros_om, futuros_owm):
        om, erro_om = _resultado(f_om)
        temp_owm, erro_owm = _resultado(f_owm)
        erros = [e for e in (erro_om, erro_owm) if e]
        registros.append(regras.avaliar_municipio(municipio, om, temp_owm, erros))

    suspeitos = [r for r in registros if r["status"] == "suspeito"]
    falhas = [r for r in registros if r["status"] == "falha"]
    proporcao = len(falhas) / len(registros)
    falhou = proporcao > PROPORCAO_MAXIMA_FALHAS

    # Grava antes de levantar a falha: uma coleta ruim também fica auditável.
    gravar_coleta(data_referencia, registros, "falha" if falhou else "ok")

    for r in suspeitos:
        logger.warning("SUSPEITO %s/%s: Open-Meteo %.1f °C x OpenWeatherMap %.1f °C (diferença %.1f °C)",
                       r["municipio"], r["uf"], r["temperatura_open_meteo_c"],
                       r["temperatura_openweather_c"], r["diferenca_temperatura_c"])
    for r in falhas:
        logger.warning("FALHA %s/%s: %s", r["municipio"], r["uf"], r["erro"])

    logger.info("Resumo: %d ok, %d suspeitos, %d com falha (%.0f%%)",
                len(registros) - len(suspeitos) - len(falhas), len(suspeitos), len(falhas), proporcao * 100)

    if falhou:
        raise ColetaComFalha(
            f"{len(falhas)} de {len(registros)} municípios falharam ({proporcao:.0%}), "
            f"acima do limite de {PROPORCAO_MAXIMA_FALHAS:.0%}: falha geral, não pontual"
        )

    # Só a data passa para o flow de indenização; os dados ficam no banco.
    Variable.set(VARIAVEL_DATA_REFERENCIA, data_referencia.isoformat(), overwrite=True)
    return {
        "data_referencia": data_referencia.isoformat(),
        "municipios": len(registros),
        "suspeitos": len(suspeitos),
        "falhas": len(falhas),
    }

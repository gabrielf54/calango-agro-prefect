"""Chamadas às duas APIs de clima.

Nenhuma mensagem de erro daqui pode conter a URL: na OpenWeatherMap a chave vai
na query string, e tanto o raise_for_status() quanto as exceções de conexão do
requests repetem a URL completa. Por isso o erro é refeito só com o nome da
fonte e o código HTTP, e o "from None" corta o encadeamento com a exceção
original (que apareceria no traceback do log).
"""

from datetime import date

import requests

from calango.config import DIAS_PASSADOS, DIAS_PREVISAO, FUSO

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPENWEATHER_URL = "https://api.openweathermap.org/data/2.5/weather"


class ErroFonte(Exception):
    """Falha numa fonte de dados, com mensagem segura para log."""


def _get_json(fonte: str, url: str, params: dict) -> dict:
    try:
        resposta = requests.get(url, params=params, timeout=15)
    except requests.RequestException as exc:
        raise ErroFonte(f"{fonte}: falha de conexão ({type(exc).__name__})") from None
    if resposta.status_code >= 400:
        raise ErroFonte(f"{fonte}: HTTP {resposta.status_code}") from None
    try:
        return resposta.json()
    except ValueError:
        raise ErroFonte(f"{fonte}: resposta não é JSON") from None


def open_meteo(latitude: float, longitude: float, data_referencia: date) -> dict:
    """Chuva dos 30 dias anteriores, previsão de hoje + 6 dias e temperatura atual."""
    dados = _get_json("Open-Meteo", OPEN_METEO_URL, {
        "latitude": latitude,
        "longitude": longitude,
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "past_days": DIAS_PASSADOS,
        "forecast_days": DIAS_PREVISAO,
        "timezone": FUSO,
    })
    try:
        dias = dados["daily"]["time"]
        chuva = dados["daily"]["precipitation_sum"]
        temperatura = dados["current"]["temperature_2m"]
    except (KeyError, TypeError):
        raise ErroFonte("Open-Meteo: resposta em formato inesperado") from None

    hoje = data_referencia.isoformat()
    passado = [mm for dia, mm in zip(dias, chuva) if dia < hoje]
    previsao = [mm for dia, mm in zip(dias, chuva) if dia >= hoje]
    if len(passado) != DIAS_PASSADOS or len(previsao) != DIAS_PREVISAO:
        raise ErroFonte(
            f"Open-Meteo: série incompleta ({len(passado)} dias passados, {len(previsao)} de previsão)"
        )
    if None in passado or None in previsao or temperatura is None:
        raise ErroFonte("Open-Meteo: dia sem medição na série")

    return {
        "chuva_30d_mm": round(sum(passado), 1),
        "previsao_7d_mm": round(sum(previsao), 1),
        "temperatura_c": float(temperatura),
        "chuva_diaria_mm": dict(zip(dias, chuva)),
    }


def openweather(latitude: float, longitude: float, chave_api: str) -> float:
    """Temperatura atual em °C."""
    dados = _get_json("OpenWeatherMap", OPENWEATHER_URL, {
        "lat": latitude,
        "lon": longitude,
        "appid": chave_api,
        "units": "metric",
    })
    try:
        return float(dados["main"]["temp"])
    except (KeyError, TypeError, ValueError):
        raise ErroFonte("OpenWeatherMap: resposta em formato inesperado") from None

import os
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

FUSO = "America/Sao_Paulo"

# Regras de negócio (enunciado, seção 3)
DIAS_PASSADOS = 30
DIAS_PREVISAO = 7
DIFERENCA_MAXIMA_TEMPERATURA_C = 3.0
PROPORCAO_MAXIMA_FALHAS = 0.20
FAIXA_ALERTA = 1.2
PREVISAO_MAXIMA_ALERTA_MM = 5.0

# Nomes no Prefect
SECRET_OPENWEATHER = "openweather-api-key"
VARIAVEL_DATA_REFERENCIA = "calango_agro_data_referencia"

CARTEIRA_CSV = Path(os.environ.get("CALANGO_CARTEIRA", "/opt/prefect/dados/carteira.csv"))


def hoje() -> date:
    return datetime.now(ZoneInfo(FUSO)).date()


def url_banco() -> str:
    url = os.environ.get("CALANGO_DB_URL")
    if not url:
        raise RuntimeError("CALANGO_DB_URL não definida (ver workers/.env.example)")
    return url

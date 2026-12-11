"""Regras de negócio, sem Prefect nem banco: fáceis de testar."""

from calango.config import (
    DIFERENCA_MAXIMA_TEMPERATURA_C,
    FAIXA_ALERTA,
    PREVISAO_MAXIMA_ALERTA_MM,
)


def avaliar_municipio(municipio: dict, open_meteo: dict | None, temperatura_owm: float | None,
                      erros: list[str]) -> dict:
    """Junta as duas fontes e classifica o município em ok, suspeito ou falha."""
    registro = {
        **municipio,
        "status": "falha",
        "chuva_30d_mm": None,
        "previsao_7d_mm": None,
        "temperatura_open_meteo_c": None,
        "temperatura_openweather_c": temperatura_owm,
        "diferenca_temperatura_c": None,
        "chuva_diaria_mm": None,
        "erro": "; ".join(erros) or None,
    }
    if open_meteo:
        registro.update({
            "chuva_30d_mm": open_meteo["chuva_30d_mm"],
            "previsao_7d_mm": open_meteo["previsao_7d_mm"],
            "temperatura_open_meteo_c": open_meteo["temperatura_c"],
            "chuva_diaria_mm": open_meteo["chuva_diaria_mm"],
        })
    # Sem as duas fontes não dá para conferir uma com a outra: conta como falha.
    if erros or open_meteo is None or temperatura_owm is None:
        return registro

    # O OpenWeatherMap devolve 2 casas decimais: comparar com 2 casas evita que 3,04 °C
    # vire 3,0 e passe como ok, e que o ruído de ponto flutuante (3,0000000001) vire suspeito.
    diferenca = round(abs(open_meteo["temperatura_c"] - temperatura_owm), 2)
    registro["diferenca_temperatura_c"] = diferenca
    registro["status"] = "suspeito" if diferenca > DIFERENCA_MAXIMA_TEMPERATURA_C else "ok"
    return registro


def decidir_apolice(apolice: dict, coleta: dict | None) -> dict:
    """Indenização, alerta, conferência manual ou sem gatilho."""
    decisao = {
        "apolice": apolice["apolice"],
        "municipio": apolice["municipio"],
        "uf": apolice["uf"],
        "cultura": apolice["cultura"],
        "limite_chuva_mm": apolice["limite_chuva_mm"],
        "valor_segurado": apolice["valor_segurado"],
        "fator": apolice["fator"],
        "chuva_30d_mm": coleta["chuva_30d_mm"] if coleta else None,
        "previsao_7d_mm": coleta["previsao_7d_mm"] if coleta else None,
        "valor_indenizacao": 0.0,
    }

    if coleta is None:
        return {**decisao, "decisao": "conferencia_manual", "motivo": "município sem coleta no dia"}
    if coleta["status"] == "falha":
        return {**decisao, "decisao": "conferencia_manual", "motivo": f"coleta falhou: {coleta['erro']}"}
    if coleta["status"] == "suspeito":
        return {**decisao, "decisao": "conferencia_manual",
                "motivo": f"fontes divergem em {coleta['diferenca_temperatura_c']} °C"}

    acumulado = coleta["chuva_30d_mm"]
    limite = apolice["limite_chuva_mm"]
    if acumulado < limite:
        valor = round(apolice["valor_segurado"] * apolice["fator"], 2)
        return {**decisao, "decisao": "indenizacao", "valor_indenizacao": valor,
                "motivo": f"{acumulado} mm < limite de {limite} mm"}
    if acumulado <= FAIXA_ALERTA * limite:
        if coleta["previsao_7d_mm"] < PREVISAO_MAXIMA_ALERTA_MM:
            return {**decisao, "decisao": "alerta",
                    "motivo": f"{acumulado} mm, até 20% acima do limite de {limite} mm, "
                              f"e previsão de {coleta['previsao_7d_mm']} mm em 7 dias"}
        return {**decisao, "decisao": "sem_gatilho",
                "motivo": f"{acumulado} mm, na faixa de alerta, mas com previsão de "
                          f"{coleta['previsao_7d_mm']} mm em 7 dias"}
    return {**decisao, "decisao": "sem_gatilho",
            "motivo": f"{acumulado} mm, acima da faixa de alerta (até {round(FAIXA_ALERTA * limite, 1)} mm)"}

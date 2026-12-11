"""Testes das regras de negócio e do tratamento de erro das APIs.

Rodam sem Prefect, sem banco e sem rede (a API é simulada):

    docker compose -f docker-compose.worker.yml run --rm -v "$PWD/tests:/opt/prefect/tests" \
        prefect-worker python -m unittest -v tests.test_regras
"""

import unittest
from unittest import mock

from calango import fontes, regras

CHAVE_FALSA = "chave-que-nao-pode-vazar-123"


def apolice(limite=150.0, valor=20000.0, fator=0.5):
    return {"apolice": "AGR-TESTE", "municipio": "Montes Claros", "uf": "MG", "cultura": "milho",
            "limite_chuva_mm": limite, "valor_segurado": valor, "fator": fator}


def coleta(acumulado, previsao=0.0, status="ok", diferenca=0.5, erro=None):
    return {"status": status, "chuva_30d_mm": acumulado, "previsao_7d_mm": previsao,
            "diferenca_temperatura_c": diferenca, "erro": erro}


class DecisaoDaApolice(unittest.TestCase):
    """Itens 6, 7 e 8 do enunciado, com limite de 150 mm (faixa de alerta até 180 mm)."""

    def decidir(self, *args, **kwargs):
        return regras.decidir_apolice(apolice(), coleta(*args, **kwargs))

    def test_indenizacao_quando_acumulado_abaixo_do_limite(self):
        d = self.decidir(149.9)
        self.assertEqual(d["decisao"], "indenizacao")
        self.assertEqual(d["valor_indenizacao"], 10000.0)  # 20.000 x 0,5

    def test_alerta_no_limite_exato_com_previsao_abaixo_de_5mm(self):
        self.assertEqual(self.decidir(150.0, previsao=4.9)["decisao"], "alerta")

    def test_alerta_em_1_2_vezes_o_limite_com_previsao_abaixo_de_5mm(self):
        d = self.decidir(180.0, previsao=0.0)
        self.assertEqual(d["decisao"], "alerta")
        self.assertEqual(d["valor_indenizacao"], 0.0)

    def test_sem_alerta_quando_a_previsao_e_5mm_ou_mais(self):
        d = self.decidir(160.0, previsao=5.0)
        self.assertEqual(d["decisao"], "sem_gatilho")
        self.assertIn("na faixa de alerta, mas com previsão de 5.0 mm", d["motivo"])

    def test_sem_alerta_acima_de_1_2_vezes_o_limite(self):
        d = self.decidir(180.1, previsao=0.0)
        self.assertEqual(d["decisao"], "sem_gatilho")
        self.assertIn("acima da faixa de alerta (até 180.0 mm)", d["motivo"])

    def test_municipio_suspeito_vai_para_conferencia_mesmo_abaixo_do_limite(self):
        d = self.decidir(10.0, status="suspeito", diferenca=4.6)
        self.assertEqual(d["decisao"], "conferencia_manual")
        self.assertEqual(d["valor_indenizacao"], 0.0)

    def test_municipio_suspeito_na_faixa_de_alerta_vai_para_conferencia(self):
        self.assertEqual(self.decidir(160.0, previsao=1.0, status="suspeito")["decisao"], "conferencia_manual")

    def test_municipio_com_falha_vai_para_conferencia(self):
        d = self.decidir(None, status="falha", erro="OpenWeatherMap: HTTP 401")
        self.assertEqual(d["decisao"], "conferencia_manual")

    def test_municipio_sem_coleta_vai_para_conferencia(self):
        self.assertEqual(regras.decidir_apolice(apolice(), None)["decisao"], "conferencia_manual")


class ConferenciaEntreFontes(unittest.TestCase):
    """Item 3: suspeito quando as temperaturas diferem em mais de 3 °C."""

    MUNICIPIO = {"municipio": "Januária", "uf": "MG", "latitude": -15.5, "longitude": -44.4}
    OPEN_METEO = {"chuva_30d_mm": 137.1, "previsao_7d_mm": 4.5, "temperatura_c": 29.3, "chuva_diaria_mm": {}}

    def avaliar(self, temperatura_owm, erros=()):
        return regras.avaliar_municipio(self.MUNICIPIO, self.OPEN_METEO, temperatura_owm, list(erros))

    def test_diferenca_de_3_graus_ainda_e_ok(self):
        self.assertEqual(self.avaliar(26.3)["status"], "ok")

    def test_diferenca_acima_de_3_graus_e_suspeito(self):
        self.assertEqual(self.avaliar(26.1)["status"], "suspeito")

    def test_diferenca_de_3_04_graus_e_suspeito(self):
        # Não pode arredondar para 3,0 antes de comparar.
        self.assertEqual(self.avaliar(26.26)["status"], "suspeito")

    def test_fonte_que_falhou_marca_o_municipio_como_falha(self):
        r = self.avaliar(None, ["OpenWeatherMap: HTTP 401"])
        self.assertEqual(r["status"], "falha")
        self.assertEqual(r["erro"], "OpenWeatherMap: HTTP 401")


class ErroDaApiSemAChave(unittest.TestCase):
    """A mensagem de erro não pode trazer a URL, que tem a chave na query string."""

    def test_http_401_nao_expoe_url_nem_chave(self):
        resposta = mock.Mock(status_code=401,
                             url=f"https://api.openweathermap.org/data/2.5/weather?appid={CHAVE_FALSA}")
        with mock.patch.object(fontes.requests, "get", return_value=resposta):
            with self.assertRaises(fontes.ErroFonte) as erro:
                fontes.openweather(-15.5, -44.4, CHAVE_FALSA)
        self.assertEqual(str(erro.exception), "OpenWeatherMap: HTTP 401")
        self.assertIsNone(erro.exception.__cause__)
        self.assertTrue(erro.exception.__suppress_context__)

    def test_falha_de_conexao_nao_expoe_url_nem_chave(self):
        falha = fontes.requests.ConnectionError(
            f"Max retries exceeded with url: /data/2.5/weather?appid={CHAVE_FALSA}")
        with mock.patch.object(fontes.requests, "get", side_effect=falha):
            with self.assertRaises(fontes.ErroFonte) as erro:
                fontes.openweather(-15.5, -44.4, CHAVE_FALSA)
        self.assertNotIn(CHAVE_FALSA, str(erro.exception))
        self.assertEqual(str(erro.exception), "OpenWeatherMap: falha de conexão (ConnectionError)")


if __name__ == "__main__":
    unittest.main()

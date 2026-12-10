"""Banco de auditoria. Cada dia é regravado inteiro numa transação: rodar de
novo a mesma data substitui o resultado, sem duplicar linhas."""

from datetime import date

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from calango.config import url_banco

ESQUEMA = """
CREATE TABLE IF NOT EXISTS coleta_municipio (
    data_referencia           date        NOT NULL,
    municipio                 text        NOT NULL,
    uf                        char(2)     NOT NULL,
    latitude                  numeric(8,4),
    longitude                 numeric(8,4),
    status                    text        NOT NULL CHECK (status IN ('ok', 'suspeito', 'falha')),
    chuva_30d_mm              numeric(7,1),
    previsao_7d_mm            numeric(7,1),
    temperatura_open_meteo_c  numeric(5,1),
    temperatura_openweather_c numeric(5,1),
    diferenca_temperatura_c   numeric(5,1),
    chuva_diaria_mm           jsonb,
    erro                      text,
    flow_run_id               uuid,
    gravado_em                timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (data_referencia, municipio, uf)
);

CREATE TABLE IF NOT EXISTS decisao_apolice (
    data_referencia   date        NOT NULL,
    apolice           text        NOT NULL,
    municipio         text        NOT NULL,
    uf                char(2)     NOT NULL,
    cultura           text,
    limite_chuva_mm   numeric(7,1),
    chuva_30d_mm      numeric(7,1),
    previsao_7d_mm    numeric(7,1),
    valor_segurado    numeric(14,2),
    fator             numeric(5,3),
    decisao           text        NOT NULL
                      CHECK (decisao IN ('indenizacao', 'alerta', 'conferencia_manual', 'sem_gatilho')),
    valor_indenizacao numeric(14,2) NOT NULL DEFAULT 0,
    motivo            text        NOT NULL,
    flow_run_id       uuid,
    gravado_em        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (data_referencia, apolice)
);
"""


def _conectar():
    return psycopg.connect(url_banco(), connect_timeout=10)


def gravar_coleta(data_referencia: date, registros: list[dict], flow_run_id: str | None) -> None:
    with _conectar() as conexao, conexao.cursor() as cursor:
        cursor.execute(ESQUEMA)
        cursor.execute("DELETE FROM coleta_municipio WHERE data_referencia = %s", (data_referencia,))
        cursor.executemany(
            """
            INSERT INTO coleta_municipio (
                data_referencia, municipio, uf, latitude, longitude, status,
                chuva_30d_mm, previsao_7d_mm, temperatura_open_meteo_c,
                temperatura_openweather_c, diferenca_temperatura_c,
                chuva_diaria_mm, erro, flow_run_id
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [(
                data_referencia, r["municipio"], r["uf"], r["latitude"], r["longitude"], r["status"],
                r["chuva_30d_mm"], r["previsao_7d_mm"], r["temperatura_open_meteo_c"],
                r["temperatura_openweather_c"], r["diferenca_temperatura_c"],
                Jsonb(r["chuva_diaria_mm"]) if r["chuva_diaria_mm"] else None,
                r["erro"], flow_run_id,
            ) for r in registros],
        )


def ler_coleta(data_referencia: date) -> dict[str, dict]:
    """Coleta do dia, indexada por "municipio/uf"."""
    with _conectar() as conexao, conexao.cursor(row_factory=dict_row) as cursor:
        cursor.execute(ESQUEMA)
        cursor.execute(
            """
            SELECT municipio, uf, status, chuva_30d_mm, previsao_7d_mm,
                   diferenca_temperatura_c, erro
              FROM coleta_municipio
             WHERE data_referencia = %s
            """,
            (data_referencia,),
        )
        coleta = {}
        for linha in cursor.fetchall():
            for campo in ("chuva_30d_mm", "previsao_7d_mm", "diferenca_temperatura_c"):
                if linha[campo] is not None:
                    linha[campo] = float(linha[campo])
            coleta[f"{linha['municipio']}/{linha['uf']}"] = linha
        return coleta


def gravar_decisoes(data_referencia: date, decisoes: list[dict], flow_run_id: str | None) -> None:
    with _conectar() as conexao, conexao.cursor() as cursor:
        cursor.execute(ESQUEMA)
        cursor.execute("DELETE FROM decisao_apolice WHERE data_referencia = %s", (data_referencia,))
        cursor.executemany(
            """
            INSERT INTO decisao_apolice (
                data_referencia, apolice, municipio, uf, cultura, limite_chuva_mm,
                chuva_30d_mm, previsao_7d_mm, valor_segurado, fator, decisao,
                valor_indenizacao, motivo, flow_run_id
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [(
                data_referencia, d["apolice"], d["municipio"], d["uf"], d["cultura"], d["limite_chuva_mm"],
                d["chuva_30d_mm"], d["previsao_7d_mm"], d["valor_segurado"], d["fator"], d["decisao"],
                d["valor_indenizacao"], d["motivo"], flow_run_id,
            ) for d in decisoes],
        )

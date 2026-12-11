"""Banco de auditoria.

Cada execução da coleta fica guardada à parte (coleta_execucao + coleta_municipio),
inclusive as que falharam: uma coleta ruim nunca apaga uma boa. A indenização usa
a última coleta bem-sucedida do dia, e cada decisão guarda o id dessa coleta.
Cada execução da indenização também fica guardada à parte (decisao_apolice por
flow_run_id): rodar de novo para a mesma data acrescenta decisões, nunca apaga
a lista que já foi usada.
"""

from datetime import date

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from calango.config import url_banco

ESQUEMA = """
CREATE TABLE IF NOT EXISTS coleta_execucao (
    flow_run_id      uuid        PRIMARY KEY,
    data_referencia  date        NOT NULL,
    situacao         text        NOT NULL CHECK (situacao IN ('ok', 'falha')),
    municipios       integer     NOT NULL,
    suspeitos        integer     NOT NULL,
    falhas           integer     NOT NULL,
    gravado_em       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS coleta_execucao_data_idx ON coleta_execucao (data_referencia, gravado_em DESC);

CREATE TABLE IF NOT EXISTS coleta_municipio (
    flow_run_id               uuid        NOT NULL REFERENCES coleta_execucao (flow_run_id),
    data_referencia           date        NOT NULL,
    municipio                 text        NOT NULL,
    uf                        char(2)     NOT NULL,
    latitude                  numeric(8,4),
    longitude                 numeric(8,4),
    status                    text        NOT NULL CHECK (status IN ('ok', 'suspeito', 'falha')),
    chuva_30d_mm              numeric(7,1),
    previsao_7d_mm            numeric(7,1),
    temperatura_open_meteo_c  numeric(5,2),
    temperatura_openweather_c numeric(5,2),
    diferenca_temperatura_c   numeric(5,2),
    chuva_diaria_mm           jsonb,
    erro                      text,
    PRIMARY KEY (flow_run_id, municipio, uf)
);

CREATE TABLE IF NOT EXISTS decisao_apolice (
    data_referencia     date        NOT NULL,
    apolice             text        NOT NULL,
    municipio           text        NOT NULL,
    uf                  char(2)     NOT NULL,
    cultura             text,
    limite_chuva_mm     numeric(7,1),
    chuva_30d_mm        numeric(7,1),
    previsao_7d_mm      numeric(7,1),
    valor_segurado      numeric(14,2),
    fator               numeric(5,3),
    decisao             text        NOT NULL
                        CHECK (decisao IN ('indenizacao', 'alerta', 'conferencia_manual', 'sem_gatilho')),
    valor_indenizacao   numeric(14,2) NOT NULL DEFAULT 0,
    motivo              text        NOT NULL,
    coleta_flow_run_id  uuid        REFERENCES coleta_execucao (flow_run_id),
    flow_run_id         uuid        NOT NULL,
    gravado_em          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (flow_run_id, apolice)
);
CREATE INDEX IF NOT EXISTS decisao_apolice_data_idx ON decisao_apolice (data_referencia, apolice, gravado_em DESC);
"""


def _conectar():
    return psycopg.connect(url_banco(), connect_timeout=10)


def gravar_coleta(data_referencia: date, registros: list[dict], situacao: str, flow_run_id: str) -> None:
    with _conectar() as conexao, conexao.cursor() as cursor:
        cursor.execute(ESQUEMA)
        cursor.execute(
            """
            INSERT INTO coleta_execucao (flow_run_id, data_referencia, situacao, municipios, suspeitos, falhas)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (flow_run_id) DO UPDATE SET situacao = EXCLUDED.situacao, gravado_em = now()
            """,
            (flow_run_id, data_referencia, situacao, len(registros),
             sum(r["status"] == "suspeito" for r in registros),
             sum(r["status"] == "falha" for r in registros)),
        )
        # Se a task de gravação for repetida (retry), a mesma run não duplica linhas.
        cursor.execute("DELETE FROM coleta_municipio WHERE flow_run_id = %s", (flow_run_id,))
        cursor.executemany(
            """
            INSERT INTO coleta_municipio (
                flow_run_id, data_referencia, municipio, uf, latitude, longitude, status,
                chuva_30d_mm, previsao_7d_mm, temperatura_open_meteo_c,
                temperatura_openweather_c, diferenca_temperatura_c, chuva_diaria_mm, erro
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [(
                flow_run_id, data_referencia, r["municipio"], r["uf"], r["latitude"], r["longitude"],
                r["status"], r["chuva_30d_mm"], r["previsao_7d_mm"], r["temperatura_open_meteo_c"],
                r["temperatura_openweather_c"], r["diferenca_temperatura_c"],
                Jsonb(r["chuva_diaria_mm"]) if r["chuva_diaria_mm"] else None, r["erro"],
            ) for r in registros],
        )


def ler_ultima_coleta_ok(data_referencia: date) -> tuple[str | None, dict[str, dict]]:
    """(id da coleta, municípios indexados por "municipio/uf") da última coleta ok do dia."""
    with _conectar() as conexao, conexao.cursor(row_factory=dict_row) as cursor:
        cursor.execute(ESQUEMA)
        cursor.execute(
            """
            SELECT flow_run_id FROM coleta_execucao
             WHERE data_referencia = %s AND situacao = 'ok'
             ORDER BY gravado_em DESC LIMIT 1
            """,
            (data_referencia,),
        )
        execucao = cursor.fetchone()
        if execucao is None:
            return None, {}
        coleta_id = execucao["flow_run_id"]
        cursor.execute(
            """
            SELECT municipio, uf, status, chuva_30d_mm, previsao_7d_mm, diferenca_temperatura_c, erro
              FROM coleta_municipio WHERE flow_run_id = %s
            """,
            (coleta_id,),
        )
        coleta = {}
        for linha in cursor.fetchall():
            for campo in ("chuva_30d_mm", "previsao_7d_mm", "diferenca_temperatura_c"):
                if linha[campo] is not None:
                    linha[campo] = float(linha[campo])
            coleta[f"{linha['municipio']}/{linha['uf']}"] = linha
        return str(coleta_id), coleta


def gravar_decisoes(data_referencia: date, decisoes: list[dict], coleta_flow_run_id: str,
                    flow_run_id: str) -> None:
    with _conectar() as conexao, conexao.cursor() as cursor:
        cursor.execute(ESQUEMA)
        # Se a task de gravação for repetida (retry), a mesma run não duplica linhas.
        cursor.execute("DELETE FROM decisao_apolice WHERE flow_run_id = %s", (flow_run_id,))
        cursor.executemany(
            """
            INSERT INTO decisao_apolice (
                data_referencia, apolice, municipio, uf, cultura, limite_chuva_mm,
                chuva_30d_mm, previsao_7d_mm, valor_segurado, fator, decisao,
                valor_indenizacao, motivo, coleta_flow_run_id, flow_run_id
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            [(
                data_referencia, d["apolice"], d["municipio"], d["uf"], d["cultura"], d["limite_chuva_mm"],
                d["chuva_30d_mm"], d["previsao_7d_mm"], d["valor_segurado"], d["fator"], d["decisao"],
                d["valor_indenizacao"], d["motivo"], coleta_flow_run_id, flow_run_id,
            ) for d in decisoes],
        )

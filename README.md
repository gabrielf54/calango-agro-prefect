# Calango Agro: monitoramento climático com Prefect

Atividade 03 de Orquestração de Workflows (pós em Engenharia de IA e MLOps, PUC Minas).

A Calango Agro vende seguro paramétrico para pequenos produtores de Minas Gerais: a indenização é paga quando a chuva acumulada nos últimos 30 dias no município da lavoura fica abaixo do limite da apólice. Este projeto troca o script que rodava no notebook de um analista por dois flows no Prefect 3.7.6, rodando em Docker com um server e vários workers.

## Como subir e executar

Pré-requisitos: Docker Desktop e uma API key do OpenWeatherMap (chave nova pode levar até 2 horas para ser ativada).

1. Suba o scheduler (Prefect server, o Postgres dele e o banco de auditoria):

   ```bash
   cd scheduler
   cp .env.example .env        # troque as duas senhas
   docker compose -f docker-compose.scheduler.yml up -d
   ```

   A interface fica em http://localhost:4200. O serviço `prefect-init` cria o work pool `calango-agro` e termina (`Exited (0)` é o esperado).

2. Cadastre a chave do OpenWeatherMap num Secret Block, pela interface: **Blocks → + → Secret**, nome `openweather-api-key`, valor = a chave. Ela não vai em nenhum arquivo do projeto.

3. Construa a imagem dos workers e registre os deployments e a Automation:

   ```bash
   cd ../workers
   cp .env.example .env        # mesma senha de CALANGO_DB_PASSWORD do scheduler/.env
   docker compose -f docker-compose.worker.yml build
   docker compose -f docker-compose.worker.yml run --rm prefect-worker python deploy.py
   ```

4. Suba os workers:

   ```bash
   docker compose -f docker-compose.worker.yml up -d --scale prefect-worker=3
   ```

5. A coleta roda sozinha todo dia às 06:00 (America/Sao_Paulo). Para rodar agora:

   ```bash
   docker compose -f docker-compose.worker.yml exec prefect-worker prefect deployment run coleta-climatica/coleta-diaria
   ```

   Se ela terminar como Completed, a Automation dispara a indenização em seguida. Acompanhe em **Runs** na interface.

6. Para reprocessar a indenização de um dia já coletado, rode o deployment com a data:

   ```bash
   docker compose -f docker-compose.worker.yml exec prefect-worker prefect deployment run indenizacao/indenizacao-pos-coleta --param data_referencia=2026-12-10
   ```

7. Para rodar os testes das regras de negócio e do tratamento de erro das APIs (sem Prefect, banco nem rede):

   ```bash
   docker compose -f docker-compose.worker.yml run --rm -v "$PWD/tests:/opt/prefect/tests" prefect-worker python -m unittest -v tests.test_regras
   ```

As evidências da execução (prints da interface do Prefect e do banco) estão em [`evidencias.pdf`](evidencias.pdf).

Para desligar: `docker compose -f docker-compose.worker.yml down` em `workers/` e depois `docker compose -f docker-compose.scheduler.yml down` em `scheduler/`. Sem `-v`, os volumes guardam os deployments, as runs e a auditoria.

## Arquitetura

```mermaid
flowchart LR
    subgraph scheduler["Máquina do scheduler"]
        server["Prefect server<br/>API + UI + agendamento<br/>Automations, Secret, Variable"]
        pg[("Postgres do Prefect")]
        db[("calango-db<br/>auditoria")]
        server --- pg
    end

    subgraph workers["Máquinas de execução"]
        w1["worker 1"]
        w2["worker 2"]
        w3["worker 3"]
    end

    om["Open-Meteo"]
    owm["OpenWeatherMap"]

    server -- "work pool calango-agro" --> w1 & w2 & w3
    w1 & w2 & w3 --> om & owm
    w1 & w2 & w3 --> db
```

O projeto tem duas pastas, uma por papel, como no laboratório do Encontro 05:

- `scheduler/`: o Prefect server (API, interface e agendamento), o Postgres de metadados dele e o `calango-db`, banco de auditoria da Calango Agro. Nenhum código de flow roda aqui.
- `workers/`: a imagem dos workers, com o código dos flows e a carteira dentro dela (`Dockerfile.worker`), o compose que sobe N workers e o `deploy.py`. Os workers escutam o work pool `calango-agro` e falam com o server e com o banco pela rede, então podem rodar em outra máquina trocando `host.docker.internal` pelo IP do scheduler.

Dois flows, ligados por uma Automation:

**`coleta-climatica`** (deployment `coleta-diaria`, cron `0 6 * * *` em America/Sao_Paulo)

1. `ler-carteira` lê o `carteira.csv` (40 apólices) e o flow tira os municípios repetidos: 20 municípios, cada um consultado uma vez.
2. `capturar-open-meteo` e `capturar-openweather` rodam com `.map()`: uma task por município e por fonte, em paralelo, cada uma com 2 novas tentativas. O Open-Meteo devolve a chuva diária dos 30 dias anteriores, a previsão de hoje até 6 dias à frente e a temperatura atual. O OpenWeatherMap devolve a temperatura atual.
3. Cada município vira `ok`, `suspeito` (as duas temperaturas diferem em mais de 3 °C) ou `falha` (uma das fontes falhou depois das tentativas).
4. `gravar-coleta` grava a execução e os 20 municípios no `calango-db`, com a data do dia e a situação da coleta (`ok` ou `falha`).
5. Se mais de 20% dos municípios falharam, o flow levanta `ColetaComFalha` e termina como Failed. Senão, grava a data na Variable `calango_agro_data_referencia` e termina como Completed.

**Automation `indenizacao-apos-coleta`**: evento `prefect.flow-run.Completed` do flow `coleta-climatica` → roda o deployment `indenizacao-pos-coleta`. Failed e Crashed não disparam nada.

**`indenizacao`** (deployment `indenizacao-pos-coleta`, sem agendamento)

1. Lê a data na Variable (ou recebe `data_referencia` como parâmetro, para reprocessar um dia).
2. `ler-coleta-do-dia` busca no banco a última coleta bem-sucedida daquela data.
3. `decidir-apolices` aplica as regras a cada apólice:
   - município suspeito ou com falha → `conferencia_manual`, sem indenização nem alerta;
   - acumulado < limite → `indenizacao`, valor = valor segurado × fator;
   - limite ≤ acumulado ≤ 1,2 × limite e previsão de 7 dias < 5 mm → `alerta`;
   - o resto → `sem_gatilho`.
4. `gravar-decisoes` grava a decisão de cada apólice com a data e o id da run de indenização, e o flow registra no log e num artifact de markdown as indenizações, os alertas e a lista de conferência manual.

As regras ficam em `workers/calango/regras.py`, sem Prefect nem banco, e as chamadas às APIs em `workers/calango/fontes.py`. Os testes em `workers/tests/test_regras.py` cobrem os limites de cada regra (inclusive o alerta, que depende do clima do dia para aparecer numa run real) e conferem que o erro da API não traz a URL nem a chave.

## O que foi decidido para cada problema do script antigo

### Não termina a tempo

O script consultava um município por vez. Agora cada município é uma task, e o `.map()` do Prefect manda todas ao mesmo tempo, sem threads escritas à mão. Na execução de teste, as 40 consultas (20 municípios × 2 fontes) levaram poucos segundos. Para os 400 municípios da próxima safra, a carga cresce em tasks dentro da mesma run, e cada run diária roda num worker. Se o volume crescer mais, dá para quebrar a carteira por região em várias runs e subir mais workers (`--scale` ou outra máquina apontando para o mesmo server), sem mudar o código dos flows. O limite passa a ser o da API: o plano gratuito do OpenWeatherMap aceita 60 chamadas por minuto, e 400 chamadas disparadas juntas receberiam HTTP 429 e derrubariam a coleta pela regra dos 20%. Para essa escala, o próximo passo é um rate limit global do Prefect (`rate_limit` com um global concurrency limit) nas tasks do OpenWeatherMap, ou um plano pago da API. Com os 20 municípios de hoje, não é necessário.

### Um erro para tudo

Cada consulta é uma task separada, com 2 novas tentativas (10 s entre elas) para erros passageiros. Se um município ainda assim falhar, o flow segue com os outros e registra qual falhou e por quê. As apólices dele vão para conferência manual. O limite de 20% separa o problema pontual do geral: se mais de 1 em cada 5 municípios falhou, o mais provável é a API fora do ar ou a chave inválida, e aí a coleta inteira termina com falha e não dispara a indenização. Pagar com metade dos dados seria pior do que não pagar no dia.

### Dados perdidos

O agendamento mora no Prefect server, não num notebook: os containers sobem com `restart: unless-stopped`, e a coleta das 06:00 não depende de ninguém ligar a máquina. O server cria as runs dos próximos dias com antecedência. Se às 06:00 nenhum worker estiver de pé, a run fica na fila marcada como atrasada e roda assim que um worker voltar. Isso aconteceu de verdade durante os testes: o ambiente Docker inteiro, que roda num notebook, estava desligado às 06:00 de 11/12, e quando voltou a run atrasada rodou sozinha, 9h35 depois (print P03c do `evidencias.pdf`). Em produção, o server fica numa máquina sempre ligada e os workers em outras. Se um dia ainda assim não rodar, a chuva não se perde: o acumulado é calculado a partir da série dos últimos 30 dias que o Open-Meteo devolve, e a coleta do dia seguinte já traz o dia que faltou. Uma coleta pode ser disparada a qualquer momento pela interface ou pelo comando do passo 5.

### Pagamento indevido

Cada município é consultado em duas fontes independentes, e a temperatura atual de uma é conferida com a da outra. Uma diferença maior que 3 °C indica que uma das estações está com defeito, e as apólices desse município vão para conferência manual em vez de gerar indenização ou alerta. A diferença é comparada com 2 casas decimais, a precisão do OpenWeatherMap, para que 3,04 °C não seja arredondado para 3,0 e passe como ok. Município sem resposta de uma das fontes também vai para a conferência. Um dia sem medição na série de chuva conta como falha, em vez de virar 0 mm. A conferência compara temperatura, que é o que as duas APIs oferecem de forma gratuita para o dia atual: uma estação que erre só a chuva e acerte a temperatura não seria pega por ela.

### Sem prova

Tudo o que foi usado e decidido em cada dia fica no `calango-db`, identificado pela data:

- `coleta_execucao`: uma linha por execução da coleta, com a data, a situação (`ok` ou `falha`) e as contagens de suspeitos e falhas.
- `coleta_municipio`: por execução e por município, a chuva de cada um dos 37 dias (`chuva_diaria_mm`), o acumulado, a previsão, as duas temperaturas, a diferença, o status e o erro, se houve.
- `decisao_apolice`: por execução da indenização, por data e por apólice, o limite, o acumulado usado, a decisão, o valor, o motivo em texto ("124.5 mm < limite de 150.0 mm") e o id da coleta que embasou a decisão (`coleta_flow_run_id`).

Cada execução da coleta fica guardada à parte, inclusive as que falharam: uma coleta ruim rodada depois nunca apaga a boa. A indenização usa a última coleta `ok` do dia. Os ids são os mesmos das runs no Prefect, então de uma decisão se chega aos logs de cada task. Para responder a uma contestação:

```bash
docker exec -it calango-db psql -U calango -d calango -c \
  "SELECT d.data_referencia, d.decisao, d.motivo, c.chuva_diaria_mm
     FROM decisao_apolice d
     JOIN coleta_municipio c ON c.flow_run_id = d.coleta_flow_run_id
                            AND c.municipio = d.municipio AND c.uf = d.uf
    WHERE d.apolice = 'AGR-0019' ORDER BY d.data_referencia DESC, d.gravado_em DESC;"
```

O banco fica fora dos workers porque coleta e indenização podem rodar em containers diferentes: um arquivo gravado por um worker não existe no outro. A Variable do Prefect também não serve para isso, porque aceita no máximo 5.000 caracteres. Por ela passa só a data de referência. Rodar a indenização de novo para a mesma data (por exemplo, porque uma segunda coleta do dia terminou bem) não apaga nada: as decisões novas entram com o id da nova run, e a lista que já tinha sido usada continua guardada. Se a task de gravação for repetida por um retry, a mesma run não duplica linhas.

### Chave exposta

A chave do OpenWeatherMap fica num Secret Block (`openweather-api-key`), guardado criptografado no banco do Prefect e mascarado na interface. A task a lê com `Secret.load(...).get()` no momento da chamada, então ela não vira parâmetro de task nem aparece no código, no repositório ou nos logs. O cuidado extra está em `fontes.py`: a mensagem do `raise_for_status()` e das exceções de conexão do `requests` traz a URL completa, com a chave na query string. O código não usa o `raise_for_status()` e refaz o erro só com a fonte e o código HTTP (`OpenWeatherMap: HTTP 401`), cortando o encadeamento com a exceção original. As senhas dos bancos ficam nos arquivos `.env`, fora do Git (`.gitignore`), e o repositório traz só os `.env.example`.

## Outras decisões

- **Prefect em vez de um cron com script:** o problema pede agendamento com fuso, novas tentativas por município, execução distribuída e um flow que reage ao fim do outro. No Prefect, isso é `@task(retries=...)`, `.map()`, work pool e Automation, sem código de infraestrutura.
- **Automation em vez de um flow chamar o outro:** a coleta não sabe que a indenização existe. Dá para mudar, pausar ou reprocessar a indenização sem tocar na coleta, e a regra "só depois de uma coleta bem-sucedida" fica num lugar só, visível na interface.
- **Work pool do tipo process com o código dentro da imagem:** é o que o enunciado pede. Mudar um flow exige `build`, subir os workers de novo e rodar o `deploy.py` outra vez.
- **Gravar a coleta antes de levantar a falha:** a coleta ruim também fica registrada, com o erro de cada município, marcada como `falha` para não ser usada pela indenização.

## Estrutura

```
scheduler/
  docker-compose.scheduler.yml   server, Postgres do Prefect, calango-db, criação do pool
  .env.example
workers/
  Dockerfile.worker              imagem dos workers, com o código e a carteira
  docker-compose.worker.yml
  deploy.py                      deployments, agendamento e Automation
  requirements.txt
  .env.example
  dados/carteira.csv
  flows/coleta.py
  flows/indenizacao.py
  calango/                       config, leitura da carteira, APIs, regras e banco
  tests/test_regras.py           testes das regras e do erro sem a chave
evidencias.pdf                   prints da execução
```

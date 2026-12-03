# 🤖 Job Alert Bot — Monitor Multi-Usuário de Vagas no WhatsApp

![Python 3.11+](https://img.shields.io/badge/Python-3.11%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Neon-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-WAL-003B57?style=for-the-badge&logo=sqlite&logoColor=white)
![WhatsApp](https://img.shields.io/badge/WhatsApp-Evolution%20API%20v2-25D366?style=for-the-badge&logo=whatsapp&logoColor=white)

Aplicação **multi-usuário (multi-tenant)**, modular e pronta para produção em **Python 3.11+** que monitora continuamente vagas de emprego no **LinkedIn, Glassdoor, Indeed e Google Jobs**, permite que cada usuário configure **suas próprias cidades, palavras-chave, termos obrigatórios e filtros de descarte diretamente pelo WhatsApp**, elimina duplicidades em 4 camadas e envia alertas ricos em Markdown automaticamente 24h por dia.

---

## ✨ Principais Funcionalidades

- **Arquitetura Multi-Usuário (SaaS no WhatsApp):**
  - Onboarding automático em 2 passos: ao enviar `"Oi"`, o bot solicita **1 ou mais cidades** (ex.: `Fortaleza, CE; Caucaia, CE`) e as **palavras-chave de busca**, iniciando o monitoramento individual imediatamente.
  - Cada pessoa gerencia seus filtros de forma independente (`/editar`, `/filtros`, `/cidades`, `/obrigatorias`, `/descarte`, `/buscar`, `/parar`, `/pausar`, `/retomar`).
- **Coleta Compartilhada Escalonável (*Scrape Once, Fan-Out*):**
  - Agrupa todos os pares únicos `(cidade, palavra-chave)` entre todos os usuários ativos, realizando apenas **1 coleta por termo/cidade** por ciclo (evitando bloqueios HTTP 429) e distribuindo os resultados filtrados individualmente.
  - Wrapper resiliente do `python-jobspy` com rate-limit aleatório, backoff exponencial e fallback automático por plataforma.
- **Deduplicação Inteligente em 4 Camadas (Zero Repetições):**
  1. URL normalizada (removendo parâmetros `utm_*` e tracking).
  2. URL direta de candidatura (`job_url_direct`).
  3. Assinatura cross-platform (`título + empresa`).
  4. Equivalência inteligente via `SequenceMatcher` (detecta pequenas variações/erros de digitação na empresa e sufixos de unidade no título sem confundir níveis de senioridade distintos como *Júnior* vs *Sênior*).
- **Persistência Dual (SQLite3 + PostgreSQL):**
  - Roda localmente com **SQLite3 em modo WAL** (`data/jobs.db`) ou em nuvem com **PostgreSQL (`DATABASE_URL`)** usando schema isolado (`job_alert_bot`) e conexão persistente com reconexão automática.
- **Painel Administrativo Exclusivo (`/admin`):**
  - Restrito ao número configurado em `ADMIN_WHATSAPP`: estatísticas globais (`/stats`), listagem de todos os números cadastrados (`/usuarios`), expulsão/bloqueio permanente (`/expulsar`) e desbloqueio (`/desbanir`).

---

## 🏗️ Arquitetura do Sistema

```mermaid
flowchart LR
    U[Usuários no WhatsApp] <-->|Mensagens e Comandos| EVO[Evolution API v2]
    EVO <-->|Webhook MESSAGES_UPSERT / REST sendText| BOT[Job Alert Bot - Python 3.11+]
    BOT -->|Scraping estruturado| JS[python-jobspy: LinkedIn, Indeed, Glassdoor, Google Jobs]
    BOT <-->|Schema isolado job_alert_bot| DB[(SQLite3 local ou PostgreSQL / Neon)]
    EVO <-->|Sessões e Cache| REDIS[(Redis / Upstash)]
```

### Estrutura de Diretórios

```text
job-alert-bot/
├── docker-compose.yml      # Orquestra Bot Python + Evolution API v2 + PostgreSQL + Redis
├── Dockerfile              # Build multi-stage slim com usuário não-root e healthcheck HTTP
├── requirements.txt        # Dependências Python 3.11+
├── .env.example            # Modelo documentado de variáveis de ambiente
├── .gitignore              # Protege segredos (.env), caches e bancos locais
├── data/.gitkeep           # Volume persistente para SQLite local
├── logs/.gitkeep           # Volume persistente para logs rotacionados
└── src/
    ├── __init__.py
    ├── main.py             # Entrypoint, webhook, onboarding, comandos, painel admin e APScheduler
    ├── config.py           # Validação tipada de configurações via pydantic-settings
    ├── database.py         # Persistência multiusuário dual (SQLite3 + PostgreSQL/Neon)
    ├── scraper.py          # Wrapper do python-jobspy com coleta compartilhada e deduplicação
    ├── filter.py           # Motor de filtragem (obrigatórias, negativas, empresas, modelos, salário)
    ├── whatsapp.py         # Cliente HTTP (httpx) + servidor webhook nativo (ThreadingHTTPServer)
    └── formatter.py        # Formatação rica em Markdown do WhatsApp (individual e lote)
```

---

## 📱 Comandos no WhatsApp

| Comando | Descrição |
| :--- | :--- |
| `/filtros` | Exibe cidades, palavras-chave, obrigatórias, descarte e status |
| `/editar` | Menu interativo numerado (`1` Busca, `2` Obrigatórias, `3` Descarte, `4` Cidades) |
| `/cidades` | Lista/edita cidades (`add`, `definir`, `remover` — suporta várias cidades) |
| `/add`, `/definir`, `/remover`, `/limpar` | Gerencia palavras-chave de busca |
| `/obrigatorias` | Gerencia palavras que a vaga **tem** que conter (`add`, `definir`, `remover`, `limpar`) |
| `/descarte` | Gerencia palavras que descartam a vaga automaticamente |
| `/buscar` | Dispara uma pesquisa imediata (com cooldown anti-abuso configurável) |
| `/parar` | Interrompe **somente a rodada atual** (continua normal no próximo ciclo) |
| `/pausar` / `/retomar` | Pausa ou retoma todas as buscas automáticas |
| `/ajuda` | Exibe todos os comandos disponíveis |
| `/admin` *(somente Admin)* | Painel de gestão: `/stats`, `/usuarios`, `/expulsar <numero>`, `/desbanir <numero>` |

---

## 🚀 Como Executar

### 1. Localmente com Docker Compose

```bash
git clone https://github.com/SEU_USUARIO/job-alert-bot.git
cd job-alert-bot
cp .env.example .env
# Preencha EVOLUTION_API_KEY, ADMIN_WHATSAPP e senhas no .env
docker compose up -d --build
```

Acesse o painel da Evolution API em `http://localhost:8080/manager`, crie a instância `job-alert-bot` (Baileys) e conecte o WhatsApp via QR Code.

### 2. Deploy em Nuvem 24h (Render + Neon + Upstash)

O projeto possui compatibilidade nativa com deploys gratuitos em nuvem:
1. Crie um banco **PostgreSQL** no [Neon](https://neon.tech) e um **Redis** no [Upstash](https://upstash.com).
2. Suba a imagem `evoapicloud/evolution-api:v2.3.8` no **Render** conectada ao Neon + Upstash.
3. Suba este repositório no **Render** (Runtime: **Docker**) definindo `DATABASE_URL` (Neon), `EVOLUTION_API_URL`, `EVOLUTION_API_KEY`, `EVOLUTION_INSTANCE` e `ADMIN_WHATSAPP`.
   - O bot detecta automaticamente `PORT` e `RENDER_EXTERNAL_URL` e registra o webhook na Evolution API sozinho.

---

## 🛠️ Stack Tecnológica

- **Linguagem:** Python 3.11+
- **Coleta de Dados:** `python-jobspy`, `pandas`
- **Persistência:** `sqlite3` (WAL) e `psycopg` v3 (PostgreSQL)
- **Agendamento:** `APScheduler` (`BlockingScheduler` + `IntervalTrigger` com jitter)
- **Validação & Logs:** `pydantic-settings`, `loguru`
- **Integração WhatsApp:** Evolution API v2 + `httpx` + `ThreadingHTTPServer`
- **Infraestrutura:** Docker (multi-stage slim), Docker Compose, Render, Neon, Upstash

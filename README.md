# ESR-TP2 — Streaming Multicast em Overlay (MEI - UMinho)

Projeto de Engenharia de Serviços em Rede (MEI — Universidade do Minho) que implementa um serviço de distribuição de vídeo em tempo real sobre uma rede Overlay com encaminhamento e replicação aplicacional (Multicast Overlay sobre UDP/RTP), tolerância a falhas e suporte multi-servidor e multi-stream.

---

## 🏗️ Arquitetura do Sistema

O sistema separa explicitamente a sinalização do transporte de vídeo em dois planos coordenados:

1. **Plano de Controlo (TCP / JSON — portas `9000` e `9001`):**
   - `src/controlo/server.py`: Bootstrapper central (porta TCP `9000`). Lê `config/topology.conf` e distribui a lista de vizinhos a cada nó.
   - `src/controlo/ott.py`: Daemon do nó overlay (porta TCP `9001` por omissão). Estabelece ligações TCP full-duplex com `HELLO` simétrico e deduplicação determinística por `node_id` em links virtuais multi-hop, mede o atraso por ligação via `PING`/`PONG` a cada 5 s (`RTT / 2`), propaga anúncios periódicos (`ANUNCIO` a cada 10 s) com métrica acumulada e vetor de caminho (`caminho`) anti-ciclos, aplica histerese anti-*flapping* (`1.0 ms`), adaptação a congestão e *make-before-break* (`ATIVA` na nova origem + `DESATIVA` na origem antiga), efetua failover imediato via `rotas_candidatas` quando um vizinho cai e suporta ativação inversa (`ATIVA`), pruning seletivo (`DESATIVA`) e teste de percurso (`TRACE`).

2. **Plano de Dados (UDP / RTP — porta `25000`):**
   - `src/dados/rtp_packet.py`: Encapsulamento de frames JPEG em pacotes RTP padrão (RFC 3550, 12 bytes, `V=2`, `PT=26`) com prefixo de fluxo: `<stream_id>|<cabeçalho_RTP_12B><payload_JPEG>`.
   - `src/dados/video_stream.py`: Leitor sequencial de ficheiros `.Mjpeg` com repetição automática em loop infinito ao atingir o EOF.
   - `src/dados/data_plane.py`:
     - `OverlayForwarder`: Escuta na porta UDP `25000`, extrai o `stream_id` (`split(b"|", 1)`) sem descodificar RTP nem JPEG (*zero-decode*), consulta os destinos ativos e replica os datagramas brutos.
     - `StreamServer`: Servidor de origem multi-stream com controlo de framerate estável (`time.perf_counter()` sem deriva). Só lê e transmite frames quando existem destinos ativos na tabela de rotas.
   - `src/dados/video_client.py`: Cliente de vídeo com interface gráfica (Tkinter + Pillow), desacoplamento via `queue.Queue(maxsize=5)` e fecho limpo via `WM_DELETE_WINDOW` (com envio automático de `DESATIVA` pelo `ott.py` ao fechar a janela).

---

## 📁 Estrutura do Repositório

| Ficheiro | Descrição |
|---|---|
| `src/controlo/server.py` | Bootstrapper TCP (porta `9000`) baseado em `config/topology.conf` |
| `src/controlo/ott.py` | Nó overlay (controlo TCP, encaminhamento com *path-vector*, failover, CLI e plano de dados) |
| `src/dados/rtp_packet.py` | Classe `RtpPacket` com codificação e descodificação RTP (12 bytes) |
| `src/dados/video_stream.py` | Classe `VideoStream` para leitura de ficheiros `.Mjpeg` em loop |
| `src/dados/data_plane.py` | Classes `OverlayForwarder` (*zero-decode*) e `StreamServer` (multi-stream) |
| `src/dados/video_client.py` | Cliente gráfico de visualização de vídeo (Tkinter + Pillow) |
| `config/topology.conf` | Topologia overlay em JSON (Cenário 3 em malha com 13 nós: `S1`, `S2`, 6 routers e 5 clientes) |
| `topologias/topology_tp2.xml` | Cenário underlay no emulador CORE (25 nós, OSPF via FRR e atrasos diferenciados) |
| `assets/movie.Mjpeg`, `assets/movie2.Mjpeg` | Dois ficheiros de vídeo distintos para demonstração multi-stream e multi-servidor |
| `scripts/launch_core.sh` | Arranca o Bootstrapper e os nós overlay no CORE a partir de `config/topology.conf` (suporta `--auto` e `--auto --with-stream`) |
| `scripts/start_node.sh` | Atalho para arrancar `boot` ou qualquer nó `ott.py` dentro de um terminal do CORE |
| `scripts/stop_core.sh` | Termina todos os processos ESR TP2 na sessão CORE ativa |
| `scripts/run_all_tests.py` | Runner único das suites automatizadas (suporta `--no-gui`) |
| `scripts/demo_video_local.py` | Demonstração visual local rápida (`StreamServer -> VideoClient`) sem CORE |
| `tests/test_standalone.py` | Suite de testes unitários e de integração do plano de dados |
| `tests/test_integration_ott.py` | Testes de integração controlo↔dados, multicast, failover, deduplicação multi-hop, histerese e congestão |
| `CONTEXT.md` | Resumo técnico detalhado da arquitetura e estado do projeto |

---

## 🚀 Como Executar

### Pré-requisitos

```bash
pip install Pillow
# Em Linux/CORE (para interface gráfica Tkinter + Pillow):
sudo apt-get install python3-tk python3-pil python3-pil.imagetk
```

### 1. Execução Rápida no CORE (Recomendada)

1. Abra `topologias/topology_tp2.xml` no CORE, clique em **Start** e aguarde ~10 s pela convergência OSPF (FRR).
2. No Ubuntu host (a partir da raiz do projeto), autorize X11 e prepare o Bootstrapper e os 13 nós overlay (sem iniciar fluxos automaticamente):
   ```bash
   xhost +local:
   ./scripts/launch_core.sh
   ```
   - Modo em background para Bootstrapper + routers intermédios: `./scripts/launch_core.sh --auto`
   - Modo totalmente automático (inclui stream em `S1` e players nos clientes): `./scripts/launch_core.sh --auto --with-stream`
   - Parar todos os processos na sessão CORE ativa: `./scripts/stop_core.sh`

### 2. Execução Manual por Nó

Dentro de cada terminal do CORE (ou via atalho `./scripts/start_node.sh`):

- **Bootstrapper (no nó `S1`, IP `10.0.19.21`):**
  ```bash
  python3 -m src.controlo.server
  # ou: ./scripts/start_node.sh boot
  ```
- **Nó Overlay (`ott.py`):**
  ```bash
  python3 -m src.controlo.ott <node_id> <bootstrapper_ip> <listen_port> [--daemon] [--stream <fluxo> <ficheiro> [fps]] [--play <fluxo>]
  ```
  *Exemplo no nó `S1`:*
  ```bash
  python3 -m src.controlo.ott S1 10.0.19.21 9001
  # ou: ./scripts/start_node.sh S1
  ```

### 3. Comandos Interativos do `ott.py`

No prompt `[<node_id>]>`:
- `vizinhos` — Lista vizinhos ativos e o atraso (`RTT/2`) medido via `PING`/`PONG`.
- `rotas` — Mostra a tabela de rotas (servidor, origem, atraso acumulado, destinos e estado ativo).
- `anunciar <fluxo> [ficheiro.Mjpeg]` — Anuncia um fluxo (e opcionalmente inicia a transmissão de um vídeo local).
- `stream <fluxo> <ficheiro.Mjpeg> [fps]` — Regista, anuncia e inicia o `StreamServer` para um fluxo (default `20` fps).
- `ativar <fluxo>` — Envia pedido `ATIVA` pelo caminho inverso para receber o fluxo.
- `desativar <fluxo>` — Envia pedido `DESATIVA` e cessa a receção local (fazendo *pruning* a montante se não restarem destinos).
- `play <fluxo>` — Ativa a rota e abre a janela do `video_client.py` (fechar a janela envia `DESATIVA` automaticamente).
- `trace <fluxo>` — Envia uma mensagem `TRACE` pelas rotas ativas para inspecionar percurso e atraso acumulado.
- `sair` — Encerra o nó, fecha sockets e termina streams/ligações de forma limpa.

*Exemplo multi-servidor / multi-stream no CORE:*
```text
# Em S1:
stream S1_V1 assets/movie.Mjpeg 20
stream S1_V2 assets/movie2.Mjpeg 20

# Em S2:
stream S2_V1 assets/movie.Mjpeg 20
stream S2_V2 assets/movie2.Mjpeg 20

# Nos clientes (ex.: n20, n21, n22):
play S1_V1
play S2_V2
```

### 4. Demonstração Local e Cliente Standalone (sem CORE)

```bash
# Demonstração local completa (StreamServer + VideoClient):
python3 scripts/demo_video_local.py

# Cliente de vídeo standalone:
python3 -m src.dados.video_client <stream_id> [--host HOST] [--port 25000] [--log-level INFO]
```

---

## 🧪 Testes Automatizados

Executar toda a bateria (plano de dados + integração controlo↔dados + teste real GUI):
```bash
python3 scripts/run_all_tests.py

# Em ambientes sem ecrã gráfico:
python3 scripts/run_all_tests.py --no-gui
```

Ou executar cada suite individualmente:
```bash
python3 -m tests.test_standalone
python3 -m tests.test_integration_ott
```

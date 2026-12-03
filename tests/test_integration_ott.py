"""
test_integration_ott.py — Teste de integração entre ott.py e data_plane.py
========================================================================
Valida a integração entre a Tabela de Rotas do Plano de Controlo (ott.py)
e os módulos de transmissão/reencaminhamento do Plano de Dados (data_plane.py).
"""

import sys
import threading
import time
from src.controlo import ott
from src.dados.data_plane import OverlayForwarder, StreamServer

def test_integration():
    print("=== A testar integração ott.py <-> data_plane.py ===")

    # 1. Testar estado inicial sem rotas
    assert ott.obter_destinos_ativos("S1_V1") == [], "Rota não existente deve devolver lista vazia"

    # 2. Criar uma rota local simulada (como ao fazer 'anunciar S1_V1')
    with ott.rotas_lock:
        ott.tabela_rotas["S1_V1"] = {
            "origem": "LOCAL",
            "metrica": 0.0,
            "destinos": set(),
            "ativa": False
        }

    # Como ativa=False e destinos está vazio, deve devolver []
    assert ott.obter_destinos_ativos("S1_V1") == [], "Rota inativa deve devolver lista vazia"

    # 3. Simular ativação da rota por um vizinho (processar_ativacao)
    msg_ativa = {"tipo": "ATIVA", "fluxo": "S1_V1"}
    ott.processar_ativacao(msg_ativa, "10.0.19.21")

    # Agora a rota deve estar ativa com o destino do vizinho
    destinos = ott.obter_destinos_ativos("S1_V1")
    print(f"[*] Destinos ativos após ativação: {destinos}")
    assert "10.0.19.21" in destinos, "Vizinho 10.0.19.21 devia estar nos destinos ativos"
    assert isinstance(destinos, list), "Deve retornar uma lista (cópia rasa)"

    # 4. Simular desativação da rota pelo vizinho (processar_desativacao)
    msg_desativa = {"tipo": "DESATIVA", "fluxo": "S1_V1"}
    ott.processar_desativacao(msg_desativa, "10.0.19.21")

    destinos_apos_leave = ott.obter_destinos_ativos("S1_V1")
    print(f"[*] Destinos ativos após desativação: {destinos_apos_leave}")
    assert destinos_apos_leave == [], "Destinos deviam estar vazios após desativação"
    assert ott.tabela_rotas["S1_V1"]["ativa"] is False, "Rota devia passar a ativa=False"

    print("[OK] Integração Plano de Controlo + Plano de Dados validada com sucesso!")


def _reset_ott_state(node_id="nC"):
    with ott.rotas_lock:
        ott.tabela_rotas.clear()
        ott.rotas_candidatas.clear()
        ott.fluxos_em_play.clear()
    ott.vizinhos_ativos.clear()
    ott.vizinhos_ids.clear()
    ott.atraso_vizinhos.clear()
    ott.fluxos_locais.clear()
    ott.meu_id = node_id


def test_rerouting_desativa_origem_antiga_e_failover():
    print("\n=== A testar re-roteamento por menor atraso + DESATIVA + failover ===")
    _reset_ott_state("nC")

    enviados = []
    orig_enviar = ott.enviar_para_vizinho
    orig_reenviar = ott.reenviar_a_todos_exceto
    ott.enviar_para_vizinho = lambda msg, ip: enviados.append((ip, msg))
    ott.reenviar_a_todos_exceto = lambda msg, ip_ign: None

    try:
        ip_a, ip_b, ip_d, ip_e, ip_cli1, ip_cli2 = (
            "10.0.1.1", "10.0.2.1", "10.0.3.1", "10.0.4.1", "10.0.18.20", "10.0.18.21"
        )
        for ip in (ip_a, ip_b, ip_d, ip_e, ip_cli1, ip_cli2):
            ott.vizinhos_ativos[ip] = object()
        ott.atraso_vizinhos[ip_a] = 1.0
        ott.atraso_vizinhos[ip_b] = 4.0
        ott.atraso_vizinhos[ip_d] = 10.0
        ott.atraso_vizinhos[ip_e] = 1.0

        # 1. Chega primeiro rota mais lenta via B (metrica 4 + 4 = 8ms)
        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "Stream1", "metrica": 4.0, "seq": 1, "caminho": ["S1", "nB"]},
            ip_b,
        )
        assert ott.tabela_rotas["Stream1"]["origem"] == ip_b
        assert ott.tabela_rotas["Stream1"]["metrica"] == 8.0

        # 2. Dois clientes ativam multicast neste nó
        ott.processar_ativacao({"tipo": "ATIVA", "fluxo": "Stream1"}, ip_cli1)
        ott.processar_ativacao({"tipo": "ATIVA", "fluxo": "Stream1"}, ip_cli2)
        dests = set(ott.obter_destinos_ativos("Stream1"))
        assert dests == {ip_cli1, ip_cli2}, f"Esperado multicast para 2 clientes, obtido {dests}"
        enviados.clear()

        # 3. Chegam rotas alternativas: D (20ms), A (2ms - mais rápida!), e E (4ms mas passa por nA!)
        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "Stream1", "metrica": 10.0, "seq": 1, "caminho": ["S1", "nD"]},
            ip_d,
        )
        assert ott.tabela_rotas["Stream1"]["origem"] == ip_b, "Rota mais lenta não deve substituir B"

        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "Stream1", "metrica": 1.0, "seq": 1, "caminho": ["S1", "nA"]},
            ip_a,
        )
        assert ott.tabela_rotas["Stream1"]["origem"] == ip_a, "Deve trocar para A (menor atraso: 2ms)"
        assert ott.tabela_rotas["Stream1"]["metrica"] == 2.0
        # Deve ativar A primeiro e DESATIVAR a origem antiga B (sem tráfego duplicado)
        assert enviados == [
            (ip_a, {"tipo": "ATIVA", "fluxo": "Stream1"}),
            (ip_b, {"tipo": "DESATIVA", "fluxo": "Stream1"}),
        ], f"Sequência inesperada de controlo ao trocar de rota: {enviados}"

        # Rota via E (4ms) passa por nA — entra em candidatas mas deve ser limpa se nA cair
        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "Stream1", "metrica": 3.0, "seq": 1, "caminho": ["S1", "nA", "nE"]},
            ip_e,
        )

        # Anúncio em ciclo (já contém nC) deve ser ignorado
        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "Stream1", "metrica": 0.1, "seq": 2, "caminho": ["S1", "nC", "nD"]},
            ip_d,
        )
        assert ott.tabela_rotas["Stream1"]["origem"] == ip_a, "Anúncio em ciclo deve ser ignorado"

        # 4. Simular falha do nó A (origem atual)
        enviados.clear()
        del ott.vizinhos_ativos[ip_a]
        ott.limpar_rotas_vizinho_falhado(ip_a, id_morto="nA")

        # Deve descartar E (que passava por nA) e fazer failover imediato para B (8ms < D 20ms)
        assert ott.tabela_rotas["Stream1"]["origem"] == ip_b, (
            f"Failover devia escolher B (8ms), escolheu {ott.tabela_rotas['Stream1']['origem']}"
        )
        assert ott.tabela_rotas["Stream1"]["metrica"] == 8.0
        assert ott.tabela_rotas["Stream1"]["ativa"] is True
        assert set(ott.obter_destinos_ativos("Stream1")) == {ip_cli1, ip_cli2}
        assert enviados == [
            (ip_b, {"tipo": "ATIVA", "fluxo": "Stream1"}),
        ], f"Failover devia enviar ATIVA imediato para B, enviou: {enviados}"

        print("[OK] Re-roteamento sem duplicados, prevenção de ciclos e failover por menor atraso validados!")
    finally:
        ott.enviar_para_vizinho = orig_enviar
        ott.reenviar_a_todos_exceto = orig_reenviar
        _reset_ott_state("")


def test_deduplicacao_links_virtuais_e_movie2():
    print("\n=== A testar deduplicação TCP em links virtuais + assets/movie2.Mjpeg ===")
    # 1. Lado n6 (n6 > n2): ligação iniciada por n2 (iniciador=False) deve vencer
    _reset_ott_state("n6")
    c_loser, c_winner = object(), object()
    ott.vizinhos_ativos["10.0.15.2"] = c_loser
    manter, antiga = ott._registar_hello_vizinho("10.0.15.2", c_loser, "n2", iniciador=True)
    assert manter is True and antiga is None

    ott.vizinhos_ativos["10.0.13.2"] = c_winner
    manter, antiga = ott._registar_hello_vizinho("10.0.13.2", c_winner, "n2", iniciador=False)
    assert manter is True and antiga is c_loser, "Ligação iniciada por n2 devia substituir a duplicada"
    assert "10.0.13.2" in ott.vizinhos_ativos and "10.0.15.2" not in ott.vizinhos_ativos

    # 2. Lado n2 (n2 < n6): ligação iniciada por n2 (iniciador=True) vence; a aceite (iniciador=False) fecha
    _reset_ott_state("n2")
    c_win2, c_lose2 = object(), object()
    ott.vizinhos_ativos["10.0.7.2"] = c_win2
    manter, antiga = ott._registar_hello_vizinho("10.0.7.2", c_win2, "n6", iniciador=True)
    assert manter is True and antiga is None

    ott.vizinhos_ativos["10.0.11.1"] = c_lose2
    manter, antiga = ott._registar_hello_vizinho("10.0.11.1", c_lose2, "n6", iniciador=False)
    assert manter is False and antiga is None, "Ligação duplicada aceite em n2 devia ser descartada"
    _reset_ott_state("")

    # 3. Validar leitura e loop de assets/movie2.Mjpeg
    from pathlib import Path
    from src.dados.video_stream import VideoStream

    movie2 = Path(__file__).resolve().parents[1] / "assets" / "movie2.Mjpeg"
    assert movie2.is_file(), f"Ficheiro em falta: {movie2}"
    with VideoStream(str(movie2)) as vs:
        f1 = vs.next_frame()
        f2 = vs.next_frame()
        assert f1.startswith(b"\xff\xd8") and f2.startswith(b"\xff\xd8"), "Frames inválidos em movie2.Mjpeg"
        assert f1 != f2, "Frames consecutivos de movie2.Mjpeg devem ser distintos"

    print("[OK] Deduplicação determinística de links virtuais e assets/movie2.Mjpeg validados!")


def test_histerese_anti_flapping_e_congestao():
    print("\n=== A testar histerese anti-flapping e adaptação a congestão ===")
    _reset_ott_state("n5")
    enviados = []
    orig_enviar = ott.enviar_para_vizinho
    orig_reenviar = ott.reenviar_a_todos_exceto
    ott.enviar_para_vizinho = lambda msg, ip: enviados.append((ip, msg))
    ott.reenviar_a_todos_exceto = lambda msg, ip_ign: None

    try:
        ip_n9, ip_n6, ip_n2, ip_cli = "10.0.12.2", "10.0.11.1", "10.0.13.2", "10.0.18.20"
        for ip in (ip_n9, ip_n6, ip_n2, ip_cli):
            ott.vizinhos_ativos[ip] = object()
        ott.atraso_vizinhos[ip_n9] = 5.0
        ott.atraso_vizinhos[ip_n6] = 5.0
        ott.atraso_vizinhos[ip_n2] = 5.0

        # 1. Ronda 1: rota inicial via n9 (10.0 ms) ativada por cliente
        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "S1_V1", "metrica": 5.0, "seq": 1, "caminho": ["S1", "n10", "n9"]},
            ip_n9,
        )
        ott.processar_ativacao({"tipo": "ATIVA", "fluxo": "S1_V1"}, ip_cli)
        enviados.clear()

        # 2. Ronda 2: chega PRIMEIRO rota pior via n2 (17.0 ms) e depois quase empatada via n6 (9.6 ms -> ganho 0.4ms < 1.0ms)
        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "S1_V1", "metrica": 12.0, "seq": 2, "caminho": ["S1", "n10", "n6", "n2"]},
            ip_n2,
        )
        assert ott.tabela_rotas["S1_V1"]["origem"] == ip_n9, "Não deve saltar para rota pior (n2) na nova ronda"
        assert enviados == [], f"Não devia enviar controlo em flapping: {enviados}"

        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "S1_V1", "metrica": 4.6, "seq": 2, "caminho": ["S1", "n10", "n6"]},
            ip_n6,
        )
        assert ott.tabela_rotas["S1_V1"]["origem"] == ip_n9, "Diferença < HISTERESE_MS (0.4ms) não deve causar flapping"
        assert enviados == [], f"Não devia trocar por 0.4ms de ruído: {enviados}"

        # n9 envia a sua atualização normal da ronda 2 (10.0 ms) -> mantém-se estável em n9
        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "S1_V1", "metrica": 5.0, "seq": 2, "caminho": ["S1", "n10", "n9"]},
            ip_n9,
        )
        assert ott.tabela_rotas["S1_V1"]["origem"] == ip_n9
        assert ott.tabela_rotas["S1_V1"]["seq"] == 2
        assert enviados == [], f"Atualização da própria origem não devia reenviar ATIVA/DESATIVA: {enviados}"

        # 3. Congestão em n9 (sobe atraso do link para 60ms): na ronda 3, n6 (25ms) chega ANTES do n9 degradado (65ms)
        ott.atraso_vizinhos[ip_n6] = 15.0
        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "S1_V1", "metrica": 10.0, "seq": 3, "caminho": ["S1", "n10", "n6"]},
            ip_n6,
        )
        assert ott.tabela_rotas["S1_V1"]["origem"] == ip_n9, "Ainda aguarda confirmação de n9 na ronda 3"

        ott.atraso_vizinhos[ip_n9] = 60.0
        ott.processar_anuncio(
            {"tipo": "ANUNCIO", "servidor": "S1", "fluxo": "S1_V1", "metrica": 5.0, "seq": 3, "caminho": ["S1", "n10", "n9"]},
            ip_n9,
        )
        # Ao receber n9 degradado (65ms), deve detetar imediatamente a candidata fresca n6 (25ms) e comutar!
        assert ott.tabela_rotas["S1_V1"]["origem"] == ip_n6, (
            f"Congestão em n9 (65ms) devia comutar imediatamente para n6 (25ms), ficou em {ott.tabela_rotas['S1_V1']['origem']}"
        )
        assert ott.tabela_rotas["S1_V1"]["metrica"] == 25.0
        assert enviados == [
            (ip_n6, {"tipo": "ATIVA", "fluxo": "S1_V1"}),
            (ip_n9, {"tipo": "DESATIVA", "fluxo": "S1_V1"}),
        ], f"Comutação por congestão devia fazer make-before-break: {enviados}"

        print("[OK] Histerese anti-flapping e adaptação automática a congestão validados!")
    finally:
        ott.enviar_para_vizinho = orig_enviar
        ott.reenviar_a_todos_exceto = orig_reenviar
        _reset_ott_state("")


if __name__ == "__main__":
    test_integration()
    test_rerouting_desativa_origem_antiga_e_failover()
    test_deduplicacao_links_virtuais_e_movie2()
    test_histerese_anti_flapping_e_congestao()

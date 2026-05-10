#!/usr/bin/env python3
"""
Roteador P2P confiável com stop-and-wait sobre UDP
Uso: python roteador.py <ID>
"""

import sys
import socket
import threading
import json
import random
import heapq
from datetime import datetime

DROP_PROB = 0.10    # probabilidade de descarte por roteador
ACK_TIMEOUT = 2.0   # segundos até retransmissão
MAX_RETRIES = 10    # tentativas máximas por mensagem


# ── Carregamento de configuração ──────────────────────────────────

def load_roteador_config(path="roteador.config"):
    """Retorna {id: (ip, porta)} a partir de roteador.config"""
    nodes = {}
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            nid, port, ip = line.split()
            nodes[int(nid)] = (ip, int(port))
    return nodes


def load_enlaces_config(path="enlaces.config"):
    """Retorna grafo não-direcionado {id: [(custo, vizinho)]} a partir de enlaces.config"""
    graph = {}
    with open(path) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            a, b, cost = line.split()
            a, b, cost = int(a), int(b), int(cost)
            graph.setdefault(a, []).append((cost, b))
            graph.setdefault(b, []).append((cost, a))
    return graph


# ── Dijkstra ─────────────────────────────────────────────────────

def dijkstra(graph, src, all_nodes):
    dist = {n: float("inf") for n in all_nodes}
    prev = {n: None for n in all_nodes}
    dist[src] = 0
    pq = [(0, src)]
    while pq:
        d, u = heapq.heappop(pq)
        if d > dist[u]:
            continue
        for cost, v in graph.get(u, []):
            nd = d + cost
            if nd < dist[v]:
                dist[v] = nd
                prev[v] = u
                heapq.heappush(pq, (nd, v))
    return dist, prev


def build_forwarding_table(prev, src, all_nodes):
    """
    Para cada destino, encontra o primeiro salto na rota mais curta
    percorrendo o array prev de Dijkstra de trás para frente.
    """
    fwd = {}
    for dst in all_nodes:
        if dst == src:
            continue
        cur = dst
        while prev.get(cur) is not None and prev[cur] != src:
            cur = prev[cur]
        if prev.get(cur) == src:
            fwd[dst] = cur
    return fwd


# ── Logger ───────────────────────────────────────────────────────

class Logger:
    def __init__(self, node_id):
        self._path = f"roteador_{node_id}.log"
        self._lock = threading.Lock()

    def log(self, category, msg):
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with self._lock:
            with open(self._path, "a") as f:
                f.write(f"[{ts}] [{category}] {msg}\n")


# ── Roteador ─────────────────────────────────────────────────────

class Router:
    def __init__(self, node_id, nodes, graph):
        self.id = node_id
        self.nodes = nodes
        self.graph = graph

        dist, prev = dijkstra(graph, node_id, nodes)
        self.dist = dist
        self.fwd_table = build_forwarding_table(prev, node_id, nodes)

        ip, port = nodes[node_id]
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((ip, port))

        self.logger = Logger(node_id)
        self._seq = 0
        self._seq_lock = threading.Lock()
        self._pending = {}           # seq -> threading.Event
        self._pending_lock = threading.Lock()
        self._delivered = set()      # (src_id, seq) já entregues — evita duplicatas
        self._delivered_lock = threading.Lock()

    def _next_seq(self):
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def _drop(self):
        return random.random() < DROP_PROB

    def _send_raw(self, pkt, dst_id):
        ip, port = self.nodes[dst_id]
        self.sock.sendto(json.dumps(pkt).encode(), (ip, port))

    # ── Envio com stop-and-wait ───────────────────────────────────

    def send_message(self, dst_id, payload):
        if len(payload) > 100:
            print("Mensagem excede 100 caracteres.")
            return
        if dst_id not in self.fwd_table:
            print(f"Destino {dst_id} inacessível a partir deste nó.")
            return

        seq = self._next_seq()
        pkt = {
            "type": "DATA",
            "seq": seq,
            "src_id": self.id,
            "dst_id": dst_id,
            "payload": payload,
        }

        evt = threading.Event()
        with self._pending_lock:
            self._pending[seq] = evt

        try:
            for attempt in range(1, MAX_RETRIES + 1):
                print(
                    f"Roteador {self.id} enviando mensagem "
                    f"(Seq: {seq}) para o destino {dst_id} "
                    f"[tentativa {attempt}]"
                )
                self._send_raw(pkt, self.fwd_table[dst_id])
                self.logger.log(
                    "ENVIADA",
                    f"Seq={seq} dst={dst_id} tentativa={attempt} payload='{payload}'"
                )

                if evt.wait(timeout=ACK_TIMEOUT):
                    print(
                        f"Roteador {self.id}: ACK recebido — "
                        f"Seq {seq} entregue ao destino {dst_id}."
                    )
                    return

                print(f"Roteador {self.id}: timeout Seq {seq}, reenviando...")

            print(
                f"Roteador {self.id}: Seq {seq} não confirmado "
                f"após {MAX_RETRIES} tentativas."
            )
            self.logger.log(
                "ENVIADA",
                f"Seq={seq} dst={dst_id} FALHOU após {MAX_RETRIES} tentativas"
            )
        finally:
            with self._pending_lock:
                self._pending.pop(seq, None)

    # ── Recebimento e encaminhamento ──────────────────────────────

    def _handle_data(self, pkt):
        seq = pkt["seq"]
        src_id = pkt["src_id"]
        dst_id = pkt["dst_id"]

        if self._drop():
            print(
                f"Roteador {self.id}: [DESCARTE] "
                f"Seq={seq} src={src_id} dst={dst_id}"
            )
            self.logger.log("DESCARTE", f"Seq={seq} src={src_id} dst={dst_id}")
            return

        if dst_id == self.id:
            key = (src_id, seq)
            with self._delivered_lock:
                is_dup = key in self._delivered
                if not is_dup:
                    self._delivered.add(key)

            if not is_dup:
                print(
                    f"Roteador {self.id}: [RECEBIDA] "
                    f"(Seq: {seq}) de {src_id}: '{pkt['payload']}'"
                )
                self.logger.log(
                    "RECEBIDA",
                    f"Seq={seq} src={src_id} payload='{pkt['payload']}'"
                )

            # Sempre envia ACK (inclusive para duplicatas) para o remetente parar de reenviar
            self._send_ack(seq, src_id)

        else:
            next_hop = self.fwd_table.get(dst_id)
            if next_hop is None:
                return  # rota desconhecida, descarta silenciosamente

            print(
                f"Roteador {self.id} encaminhando mensagem "
                f"(Seq: {seq}) para o destino {dst_id}"
            )
            self.logger.log(
                "ENCAMINHADA",
                f"Seq={seq} src={src_id} dst={dst_id} next_hop={next_hop}"
            )
            self._send_raw(pkt, next_hop)

    def _send_ack(self, seq, dst_id):
        ack = {"type": "ACK", "seq": seq, "src_id": self.id, "dst_id": dst_id}
        self._send_raw(ack, dst_id)

    def _handle_ack(self, pkt):
        with self._pending_lock:
            evt = self._pending.get(pkt["seq"])
        if evt:
            evt.set()

    def _listen(self):
        while True:
            try:
                data, _ = self.sock.recvfrom(65535)
                pkt = json.loads(data.decode())
                ptype = pkt.get("type")
                if ptype == "DATA":
                    self._handle_data(pkt)
                elif ptype == "ACK":
                    self._handle_ack(pkt)
            except json.JSONDecodeError:
                pass
            except Exception as e:
                print(f"[ERRO listener] {e}", file=sys.stderr)

    # ── Interface ─────────────────────────────────────────────────

    def start(self):
        threading.Thread(target=self._listen, daemon=True).start()
        self._print_table()

    def _print_table(self):
        try:
            from rich.table import Table
            from rich.console import Console
            c = Console()
            t = Table(
                title=f"Tabela de Encaminhamento — Roteador {self.id}",
                border_style="blue",
            )
            t.add_column("Destino", style="cyan", justify="center")
            t.add_column("Próximo Salto", style="green", justify="center")
            t.add_column("Custo Total", style="yellow", justify="center")
            for dst in sorted(self.fwd_table):
                cost = self.dist.get(dst, "?")
                t.add_row(str(dst), str(self.fwd_table[dst]), str(cost))
            c.print(t)
        except ImportError:
            print(f"\nTabela de Encaminhamento — Roteador {self.id}")
            for dst in sorted(self.fwd_table):
                print(f"  dst={dst}  next_hop={self.fwd_table[dst]}  custo={self.dist.get(dst)}")

    def menu(self):
        try:
            from rich.console import Console
            pr = Console().print
        except ImportError:
            pr = print

        while True:
            pr(f"\n[bold]Roteador {self.id}[/bold]")
            pr("  1 - Enviar mensagem")
            pr("  2 - Sair")
            op = input(">>> ").strip()
            if op == "1":
                try:
                    dst = int(input("ID do destino: ").strip())
                except ValueError:
                    print("ID inválido.")
                    continue
                if dst not in self.nodes or dst == self.id:
                    print("Destino inválido.")
                    continue
                msg = input("Mensagem (máx 100 chars): ").strip()
                self.send_message(dst, msg)
            elif op == "2":
                break
            else:
                print("Opção inválida.")


# ── Ponto de entrada ─────────────────────────────────────────────

def main():
    if len(sys.argv) != 2:
        print("Uso: python roteador.py <ID>")
        sys.exit(1)

    try:
        node_id = int(sys.argv[1])
    except ValueError:
        print("ID deve ser um inteiro.")
        sys.exit(1)

    nodes = load_roteador_config()
    graph = load_enlaces_config()

    if node_id not in nodes:
        print(f"ID {node_id} não encontrado em roteador.config")
        sys.exit(1)

    router = Router(node_id, nodes, graph)
    router.start()
    try:
        router.menu()
    except KeyboardInterrupt:
        print(f"\nRoteador {node_id} encerrado.")


if __name__ == "__main__":
    main()

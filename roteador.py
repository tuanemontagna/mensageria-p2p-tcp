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

from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from rich.rule import Rule
from rich import box

console = Console()

DROP_PROB = 0.10    # probabilidade de descarte por roteador
ACK_TIMEOUT = 2.0   # segundos até retransmissão
MAX_RETRIES = 10    # tentativas máximas por mensagem


# ── Helpers visuais ───────────────────────────────────────────────

def _ts():
    return datetime.now().strftime("%H:%M:%S")

def log_event(icon, style, label, msg):
    console.print(f"[dim]{_ts()}[/dim]  {icon} [bold {style}]{label}[/bold {style}]  {msg}")


# ── Carregamento de configuração ──────────────────────────────────

def load_roteador_config(path="roteador.config"):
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
        self._pending = {}
        self._pending_lock = threading.Lock()
        self._delivered = set()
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
            console.print("[bold red]Erro:[/bold red] Mensagem excede 100 caracteres.")
            return
        if dst_id not in self.fwd_table:
            console.print(f"[bold red]Erro:[/bold red] Destino [cyan]{dst_id}[/cyan] inacessível a partir deste nó.")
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
                log_event(
                    "->", "yellow",
                    "ENVIANDO",
                    f"seq=[bold]{seq}[/bold]  dst=[cyan]{dst_id}[/cyan]  "
                    f"tentativa=[magenta]{attempt}/{MAX_RETRIES}[/magenta]  "
                    f"msg=[italic]\"{payload}\"[/italic]"
                )
                self._send_raw(pkt, self.fwd_table[dst_id])
                self.logger.log("ENVIADA", f"Seq={seq} dst={dst_id} tentativa={attempt} payload='{payload}'")

                if evt.wait(timeout=ACK_TIMEOUT):
                    log_event(
                        "✓", "green",
                        "CONFIRMADO",
                        f"seq=[bold]{seq}[/bold]  dst=[cyan]{dst_id}[/cyan]  entregue com sucesso"
                    )
                    return

                log_event(
                    "~", "dark_orange",
                    "TIMEOUT  ",
                    f"seq=[bold]{seq}[/bold]  aguardando ACK... reenviando"
                )

            log_event(
                "✗", "red",
                "FALHA    ",
                f"seq=[bold]{seq}[/bold]  dst=[cyan]{dst_id}[/cyan]  "
                f"sem confirmação após [bold]{MAX_RETRIES}[/bold] tentativas"
            )
            self.logger.log("ENVIADA", f"Seq={seq} dst={dst_id} FALHOU após {MAX_RETRIES} tentativas")
        finally:
            with self._pending_lock:
                self._pending.pop(seq, None)

    # ── Recebimento e encaminhamento ──────────────────────────────

    def _handle_data(self, pkt):
        seq = pkt["seq"]
        src_id = pkt["src_id"]
        dst_id = pkt["dst_id"]

        if self._drop():
            log_event(
                "x", "red",
                "DESCARTE ",
                f"seq=[bold]{seq}[/bold]  src=[cyan]{src_id}[/cyan]  dst=[cyan]{dst_id}[/cyan]"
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
                log_event(
                    "v", "green",
                    "RECEBIDA ",
                    f"seq=[bold]{seq}[/bold]  src=[cyan]{src_id}[/cyan]  "
                    f"msg=[italic]\"{pkt['payload']}\"[/italic]"
                )
                self.logger.log("RECEBIDA", f"Seq={seq} src={src_id} payload='{pkt['payload']}'")

            # Sempre envia ACK (inclusive para duplicatas) para o remetente parar de reenviar
            self._send_ack(seq, src_id)

        else:
            next_hop = self.fwd_table.get(dst_id)
            if next_hop is None:
                return

            log_event(
                ">>", "blue",
                "ENCAMINHA",
                f"Roteador [bold]{self.id}[/bold] encaminhando mensagem "
                f"(Seq: [bold]{seq}[/bold]) para o destino [cyan]{dst_id}[/cyan]  "
                f"next_hop=[magenta]{next_hop}[/magenta]"
            )
            self.logger.log("ENCAMINHADA", f"Seq={seq} src={src_id} dst={dst_id} next_hop={next_hop}")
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
                console.print(f"[red][ERRO listener][/red] {e}", file=sys.stderr)

    # ── Interface ─────────────────────────────────────────────────

    def start(self):
        threading.Thread(target=self._listen, daemon=True).start()
        self._print_table()

    def _print_table(self):
        ip, port = self.nodes[self.id]
        console.print()
        console.print(Panel(
            f"[bold cyan]Roteador {self.id}[/bold cyan]  |  "
            f"[dim]{ip}:{port}[/dim]",
            title="[bold blue]Rede P2P — Stop-and-Wait[/bold blue]",
            border_style="blue",
            expand=False,
        ))

        t = Table(
            title=f"Tabela de Encaminhamento",
            border_style="blue",
            box=box.ROUNDED,
            show_lines=True,
        )
        t.add_column("Destino", style="cyan", justify="center")
        t.add_column("Próximo Salto", style="green", justify="center")
        t.add_column("Custo Total", style="yellow", justify="center")
        for dst in sorted(self.fwd_table):
            cost = self.dist.get(dst, "?")
            t.add_row(str(dst), str(self.fwd_table[dst]), str(cost))
        console.print(t)
        console.print()

    def menu(self):
        while True:
            console.print(Rule(f"[bold blue]Roteador {self.id}[/bold blue]", style="blue"))
            console.print("  [bold cyan]1[/bold cyan]  Enviar mensagem")
            console.print("  [bold cyan]2[/bold cyan]  Sair")
            console.print()

            op = console.input("[bold blue]>>>[/bold blue] ").strip()

            if op == "1":
                try:
                    dst_raw = console.input("[cyan]ID do destino:[/cyan] ").strip()
                    dst = int(dst_raw)
                except ValueError:
                    console.print("[red]ID inválido.[/red]")
                    continue
                if dst not in self.nodes or dst == self.id:
                    console.print("[red]Destino inválido.[/red]")
                    continue
                msg = console.input("[cyan]Mensagem (máx 100 chars):[/cyan] ").strip()
                console.print()
                self.send_message(dst, msg)
                console.input("\n[dim]Pressione ENTER para voltar ao menu...[/dim]")

            elif op == "2":
                break
            else:
                console.print("[red]Opção inválida.[/red]")


# ── Ponto de entrada ─────────────────────────────────────────────

def main():
    if len(sys.argv) != 2:
        console.print("[red]Uso:[/red] python roteador.py <ID>")
        sys.exit(1)

    try:
        node_id = int(sys.argv[1])
    except ValueError:
        console.print("[red]ID deve ser um inteiro.[/red]")
        sys.exit(1)

    nodes = load_roteador_config()
    graph = load_enlaces_config()

    if node_id not in nodes:
        console.print(f"[red]ID {node_id} não encontrado em roteador.config[/red]")
        sys.exit(1)

    router = Router(node_id, nodes, graph)
    router.start()
    try:
        router.menu()
    except KeyboardInterrupt:
        pass
    finally:
        console.print(f"\n[dim]Roteador {node_id} encerrado.[/dim]")


if __name__ == "__main__":
    main()

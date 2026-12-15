"""Loopback-only TCP gate. Interrupts connections accepted by this gate only."""
import select
import socket
import socketserver
import threading
from contextlib import contextmanager


class Relay(socketserver.BaseRequestHandler):
    def handle(self):
        gate = self.server
        with gate.lock:
            if gate.offline:
                return
            gate.clients.add(self.request)
        try:
            with socket.create_connection(("127.0.0.1", gate.upstream), timeout=3) as upstream:
                upstream.settimeout(None)
                peers = {self.request: upstream, upstream: self.request}
                while True:
                    for source in select.select(list(peers), [], [])[0]:
                        data = source.recv(65536)
                        if not data:
                            return
                        peers[source].sendall(data)
        except OSError:
            # A disconnected client or a deliberate shutdown ends this pair.
            pass
        finally:
            with gate.lock:
                gate.clients.discard(self.request)


class Gate(socketserver.ThreadingTCPServer):
    daemon_threads = True
    request_queue_size = 64

    def __init__(self, upstream):
        super().__init__(("127.0.0.1", 0), Relay)
        self.port = self.server_address[1]
        self.upstream = upstream
        self.clients = set()
        self.lock = threading.Lock()
        self.offline = False

    @contextmanager
    def disconnect(self):
        with self.lock:
            self.offline = True
            for client in self.clients:
                try:
                    client.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        try:
            yield
        finally:
            with self.lock:
                self.offline = False


@contextmanager
def link(port):
    with Gate(port) as gate:
        thread = threading.Thread(target=gate.serve_forever, daemon=True)
        thread.start()
        try:
            yield gate
        finally:
            gate.shutdown()
            thread.join()

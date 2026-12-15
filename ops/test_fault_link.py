import socket
import socketserver
import threading
import unittest
from fault_link import link


class Echo(socketserver.BaseRequestHandler):
    def handle(self):
        while data := self.request.recv(64):
            self.request.sendall(data)


class LinkTest(unittest.TestCase):
    def test_cut_existing_reject_new_and_restore_after_error(self):
        with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Echo) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                with link(server.server_address[1]) as gate:
                    address = ("127.0.0.1", gate.port)
                    with socket.create_connection(address, timeout=2) as old:
                        old.sendall(b"a")
                        self.assertEqual(b"a", old.recv(1))
                        with self.assertRaisesRegex(RuntimeError, "injected"):
                            with gate.disconnect():
                                self.assertEqual(b"", old.recv(1))
                                with socket.create_connection(address, timeout=2) as new:
                                    self.assertEqual(b"", new.recv(1))
                                with socket.create_connection(server.server_address, timeout=2) as direct:
                                    direct.sendall(b"b")
                                    self.assertEqual(b"b", direct.recv(1))
                                raise RuntimeError("injected")
                    with socket.create_connection(address, timeout=2) as restored:
                        restored.sendall(b"c")
                        self.assertEqual(b"c", restored.recv(1))
            finally:
                server.shutdown()
                thread.join()


if __name__ == "__main__":
    unittest.main()

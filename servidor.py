"""Mini 'nc -lk': servidor TCP que envia a Spark las lineas que se le pidan."""
import socket, threading, queue, select

class Servidor:
    def __init__(self, puerto=9999):
        self.q = queue.Queue()
        self.s = socket.socket(); self.s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.s.bind(("0.0.0.0", puerto)); self.s.listen(5)
        threading.Thread(target=self._run, daemon=True).start()

    def _viva(self, c):
        r, _, _ = select.select([c], [], [], 0)
        return not (r and c.recv(1, socket.MSG_PEEK) == b"")

    def _run(self):
        while True:
            c, _ = self.s.accept()
            try:
                while self._viva(c):
                    try:
                        linea = self.q.get(timeout=0.2)
                    except queue.Empty:
                        continue
                    if not self._viva(c):
                        self.q.put(linea); break
                    c.sendall((linea + "\n").encode())
            except OSError:
                pass
            finally:
                c.close()

    def enviar(self, linea):
        self.q.put(linea)

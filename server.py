"""server.py - Yerel web arayüzü. Çalıştır: python server.py [web_port]
Tarayıcı <-> bu sunucu (HTTP + SSE), bu sunucu <-> diğer kişiler (asyncio TCP, p2p_node.py).
Ek paket gerekmez."""
import json, pathlib, queue, socket, sys, threading, webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from p2p_node import P2PNode

ROOT = pathlib.Path(__file__).parent
events, subs, lock = queue.Queue(), [], threading.Lock()
node = None


def fanout():  # node kuyruğu -> bağlı tüm tarayıcı sekmeleri
    while True:
        ev = events.get()
        with lock:
            for q in subs:
                q.put(ev)


def local_ip():
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        s.connect(("10.255.255.255", 1))
        return s.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        s.close()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, body: bytes, ctype="application/json", code=200):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj, code=200):
        self._send(json.dumps(obj).encode(), code=code)

    def do_GET(self):
        if self.path == "/":
            self._send((ROOT / "index.html").read_bytes(), "text/html; charset=utf-8")
        elif self.path == "/api/info":
            self._json({"ip": local_ip()})
        elif self.path == "/events":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            q = queue.Queue()
            with lock:
                subs.append(q)
            try:
                while True:
                    try:
                        self.wfile.write(f"data: {json.dumps(q.get(timeout=15))}\n\n".encode())
                    except queue.Empty:
                        self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
            except OSError:
                pass
            finally:
                with lock:
                    subs.remove(q)
        else:
            self._send(b"{}", code=404)

    def do_POST(self):
        global node
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
        route = self.path.removeprefix("/api/")
        try:
            if route == "start":
                if node is None:
                    node = P2PNode(body["name"], events)
                    node.start()
                return self._json({"ok": True})
            if node is None:
                return self._json({"error": "Önce adını yaz."}, 400)
            if route == "listen":
                node.listen(int(body["port"]))
            elif route == "connect":
                node.connect(body["host"], int(body["port"]))
            elif route == "send":
                return self._json({"id": node.send_message(body["text"])})
            elif route == "file":
                return self._json({"id": node.send_file(body["name"], body["data"], int(body["size"]))})
            elif route == "typing":
                node.send_typing(bool(body["is_typing"]))
            elif route == "ack":
                node.send_ack(body["id"], body["status"])
            else:
                return self._json({"error": "bilinmeyen istek"}, 404)
            self._json({"ok": True})
        except (KeyError, ValueError) as e:
            self._json({"error": f"Geçersiz istek: {e}"}, 400)


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8080
    threading.Thread(target=fanout, daemon=True).start()
    srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    srv.daemon_threads = True
    print(f"Arayüz: http://localhost:{port}   (kapatmak için Ctrl+C)")
    webbrowser.open(f"http://localhost:{port}")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        if node:
            node.stop()

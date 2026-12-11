"""p2p_node.py - Asenkron TCP düğümü (hem sunucu hem istemci).

asyncio döngüsü ayrı bir thread'de çalışır. UI ile iletişim:
  UI -> Node : node.listen(), node.connect(), node.send_message() ... (thread-safe)
  Node -> UI : ui_queue (queue.Queue) içine olay sözlükleri konur.
UI thread'ine ASLA doğrudan dokunulmaz.

Kuyruk olayları: listening, peer_joined, peer_left, msg, typing, ack, error, info
"""
import asyncio
import queue
import threading
import uuid

import protocol as P


class P2PNode:
    def __init__(self, username: str, ui_queue: "queue.Queue"):
        self.username = username
        self.peer_id = "p-" + uuid.uuid4().hex[:6]
        self.ui_queue = ui_queue
        self.listen_port = 0
        self._loop = None
        self._thread = None
        self._server = None
        self._peers = {}  # writer -> {"name": str, "addr": str}
        self._ready = threading.Event()

    # ------------------------------------------------------------ yaşam döngüsü
    def start(self):
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()
        self._ready.wait()

    def _run(self):
        self._loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self._loop)
        self._ready.set()
        try:
            self._loop.run_forever()
        finally:
            self._loop.close()

    def stop(self):
        """Temiz kapanış: bye gönder, soketleri ve sunucuyu kapat."""
        if not self._loop or self._loop.is_closed():
            return
        fut = self._submit(self._shutdown())
        try:
            fut.result(timeout=3)
        except Exception:
            pass
        self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread:
            self._thread.join(timeout=2)

    async def _shutdown(self):
        await self._broadcast(P.make_packet(P.BYE, **{"from": self.username, "reason": "disconnect"}))
        if self._server:
            self._server.close()
        for w in list(self._peers):
            w.close()
        await asyncio.sleep(0.1)

    # ------------------------------------------------------------ yardımcılar
    def _submit(self, coro):
        return asyncio.run_coroutine_threadsafe(coro, self._loop)

    def _emit(self, event: str, **data):
        self.ui_queue.put({"event": event, **data})

    @property
    def peer_names(self):
        return [p["name"] for p in self._peers.values()]

    # ------------------------------------------------------------ UI -> Node API
    def listen(self, port: int):
        self._submit(self._listen(port))

    def connect(self, host: str, port: int):
        self._submit(self._connect(host, port))

    def send_message(self, text: str) -> str:
        """Mesajı tüm bağlı eşlere yollar; mesaj id'sini döndürür."""
        msg_id = P.new_msg_id()
        names = self.peer_names
        to = names[0] if len(names) == 1 else "*"
        pkt = P.make_packet(P.MSG, id=msg_id, to=to, text=text, ts=P.now_ts(), **{"from": self.username})
        self._submit(self._broadcast(pkt))
        return msg_id

    def send_file(self, name: str, data_b64: str, size: int) -> str:
        fid = "f-" + P.new_msg_id()[2:]
        pkt = P.make_packet(P.FILE, id=fid, name=name, size=size, data=data_b64, ts=P.now_ts(), **{"from": self.username})
        self._submit(self._broadcast(pkt))
        return fid

    def send_typing(self, is_typing: bool):
        pkt = P.make_packet(P.TYPING, is_typing=is_typing, **{"from": self.username})
        self._submit(self._broadcast(pkt))

    def send_ack(self, msg_id: str, status: str):
        pkt = P.make_packet(P.ACK, id=msg_id, status=status, **{"from": self.username})
        self._submit(self._broadcast(pkt))

    # ------------------------------------------------------------ ağ (asyncio)
    async def _listen(self, port: int):
        if self._server:
            self._emit("error", text="Zaten dinleniyor.")
            return
        try:
            self._server = await asyncio.start_server(
                self._handle, "0.0.0.0", port, limit=P.MAX_LINE
            )
        except OSError as e:
            self._emit("error", text=f"Port {port} dinlenemedi: {e.strerror or e}")
            return
        self.listen_port = self._server.sockets[0].getsockname()[1]
        self._emit("listening", port=self.listen_port)

    async def _connect(self, host: str, port: int):
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port, limit=P.MAX_LINE), timeout=5
            )
        except asyncio.TimeoutError:
            self._emit("error", text=f"{host}:{port} zaman aşımı.")
            return
        except OSError as e:
            self._emit("error", text=f"{host}:{port} bağlanılamadı: {e.strerror or e}")
            return
        await self._handle(reader, writer)

    async def _handle(self, reader, writer):
        """Bir eş bağlantısının tüm yaşam döngüsü (gelen ve giden için ortak)."""
        sock = writer.get_extra_info("peername")
        addr = f"{sock[0]}:{sock[1]}" if sock else "?"
        self._peers[writer] = {"name": addr, "addr": addr, "joined": False}
        reason = "bağlantı koptu"
        try:
            writer.write(P.encode(P.make_packet(
                P.HELLO, peer_id=self.peer_id, port=self.listen_port, **{"from": self.username})))
            await writer.drain()
            while True:
                line = await reader.readline()
                if not line:  # karşı taraf kapattı (EOF)
                    break
                try:
                    packet = P.decode(line)
                except P.ProtocolError as e:
                    self._emit("error", text=f"{self._peers[writer]['name']}: {e}")
                    continue  # bozuk satır bağlantıyı düşürmez
                if await self._dispatch(writer, packet):
                    reason = "temiz kapanış"
                    break
        except (ConnectionResetError, BrokenPipeError, asyncio.IncompleteReadError):
            pass
        except ValueError:  # satır MAX_LINE'ı aştı
            reason = "çok büyük paket"
            self._emit("error", text="Çok büyük paket alındı, bağlantı kapatıldı.")
        finally:
            info = self._peers.pop(writer, None)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass
            if info and info["joined"]:
                self._emit("peer_left", name=info["name"], reason=reason)

    async def _dispatch(self, writer, pkt) -> bool:
        """Paketi işler. True dönerse bağlantı kapatılır (bye)."""
        t = pkt["type"]
        peer = self._peers[writer]
        if t == P.HELLO:
            peer["name"], peer["joined"] = pkt["from"], True
            self._emit("peer_joined", name=pkt["from"], peer_id=pkt["peer_id"], addr=peer["addr"])
        elif t in (P.MSG, P.FILE):
            self._emit("msg" if t == P.MSG else "file", packet=pkt)
            ack = P.make_packet(P.ACK, id=pkt["id"], status="delivered", **{"from": self.username})
            await self._send(writer, ack)
        elif t == P.TYPING:
            self._emit("typing", name=pkt["from"], is_typing=bool(pkt["is_typing"]))
        elif t == P.ACK:
            self._emit("ack", id=pkt["id"], status=pkt["status"], name=pkt["from"])
        elif t == P.BYE:
            return True
        return False

    async def _send(self, writer, pkt):
        try:
            writer.write(P.encode(pkt))
            await writer.drain()
        except (ConnectionResetError, BrokenPipeError, OSError):
            self._peers.pop(writer, None)  # ölü soketi listeden çıkar

    async def _broadcast(self, pkt):
        for w in list(self._peers):
            await self._send(w, pkt)

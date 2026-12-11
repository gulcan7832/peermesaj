# PeerMesaj

Merkezi bir sunucu olmadan, mesaj ve dosyaların doğrudan kişiden kişiye (**P2P**) iletildiği hafif ve bağımlılıksız mesajlaşma uygulaması.

🌐 **Canlı Web Sitesi:** https://gulcan7832.github.io/peermesaj/

## Özellikler

- **Çift Mod Desteği (Otomatik Algılama):**
  - **Tarayıcı P2P Modu (WebRTC):** GitHub Pages üzerinden hiçbir kurulum yapmadan davet linki/kodu ile doğrudan tarayıcıdan tarayıcıya mesajlaşma ve dosya paylaşımı.
  - **Yerel IP / TCP Modu (Python):** Aynı ağda veya erişilebilir IP adresleri arasında doğrudan TCP soketleri üzerinden `IP:Port` ile bağlantı.
- **Gerçek Zamanlı Mesajlaşma:** Anlık mesaj iletimi, yazıyor göstergesi (`... yazıyor…`) ve iletildi (`✓`) / okundu (`✓✓`) bilgisi.
- **Dosya Paylaşımı:** 5 MB'a kadar doğrudan P2P dosya gönderimi (WebRTC modunda parçalı aktarım ve ilerleme çubuğu destekli).
- **Sıfır Harici Bağımlılık:** Python standart kütüphanesi (`asyncio`, `http.server`, `socket`, `threading`) ve saf HTML/CSS/JS ile çalışır.
- **Koyu / Açık Tema:** Sistem temasına otomatik uyum sağlar.

## Kullanım

### 1. Canlı Web Sitesi Üzerinden (Kurulumsuz)

1. [PeerMesaj](https://gulcan7832.github.io/peermesaj/) sayfasını açın ve adınızı yazın.
2. **Oda Başlat (Davet Oluştur)** butonuna basın ve oluşan **Davet Linkini** veya **Davet Kodunu** karşı tarafa gönderin.
3. Karşı taraf linki açıp (veya kodu yapıştırıp) **Yanıt Kodu Oluştur** dedikten sonra oluşan yanıt kodunu size göndersin.
4. Yanıt kodunu yapıştırıp **Bağlantıyı Tamamla** dediğinizde doğrudan P2P sohbet başlar.

### 2. Yerel Bilgisayarda IP/TCP Modu ile Çalıştırma

Python 3.10+ yüklü herhangi bir bilgisayarda ek paket kurmadan başlatabilirsiniz:

```bash
python server.py
```

İsteğe bağlı olarak farklı bir web arayüz portu belirtebilirsiniz (varsayılan `8080`):

```bash
python server.py 8081
```

Tarayıcı otomatik açıldığında:
- Adınızı yazın ve **Dinle** diyerek bir TCP portu (varsayılan `5001`) açın.
- Karşı taraf sizin görünen `IP:Port` adresinizi girip **Bağlan** dediğinde doğrudan TCP bağlantısı kurulur.

## Proje Yapısı

| Dosya | Açıklama |
| --- | --- |
| `index.html` | Çift modlu (Yerel TCP & WebRTC P2P) tek dosyalı web arayüzü |
| `server.py` | Tarayıcı ile `P2PNode` arasında HTTP + SSE köprüsü kuran yerel sunucu |
| `p2p_node.py` | Hem sunucu hem istemci olarak çalışan asenkron (`asyncio`) TCP P2P düğümü |
| `protocol.py` | Satır çerçevelemeli JSON paket protokolü (`hello`, `msg`, `file`, `typing`, `ack`, `bye`) |

## Paket Protokolü

Yerel TCP modunda her paket UTF-8 kodlu tek satırlık JSON nesnesidir ve `\n` ile sonlanır:

- `hello` — Eş tanıtımı (`from`, `peer_id`, `port`)
- `msg` — Metin mesajı (`id`, `from`, `to`, `text`, `ts`)
- `file` — Base64 kodlu dosya paketi (`id`, `from`, `name`, `size`, `data`, `ts`)
- `typing` — Yazıyor durumu (`from`, `is_typing`)
- `ack` — İletildi / okundu onayı (`id`, `status`, `from`)
- `bye` — Temiz bağlantı kapanışı (`from`, `reason`)

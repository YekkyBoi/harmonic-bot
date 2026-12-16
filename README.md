# harmonic-bot

- `/webhook`: Harmonik formasyon sinyallerini Telegram'a iletir.
- `/v2`: Yekta Quant V2 **sanal** işlem paneli. Gerçek emir göndermez.

## Yekta Quant V2 (sanal)

`quant/engine.py`, YektaQuant-V2.zip içindeki `engine.js` dosyasının birebir Python karşılığıdır. Aynı veriyle aynı sonucu verir: 2025-01-01 → 2026-12-15 testinde V2 581 işlemde 10.000 → 9.666,19 USDT oldu. Strateji mantığı değiştirilmedi.

**Kârlılık kanıtlanmadı.** Komisyon, spread ve kayma sıfır alındığında bile beş modelin beşi de test döneminde zarar etti (V2: 9.911 USDT, kâr faktörü 0,87). Gerçek parayla kullanılmamalıdır.

### Çalıştırma

Ortam değişkenleri:

| Değişken | Açıklama |
|---|---|
| `V2_ENABLED=1` | Sanal işlem döngüsünü başlatır (60 sn'de bir fiyat, 4 saatte bir sinyal) |
| `TELEGRAM_TOKEN`, `TELEGRAM_CHAT_ID` | İşlem bildirimleri |
| `ADMIN_TOKEN` | `POST /v2/pause`, `/v2/resume`, `/v2/tick` için `X-Admin-Token` başlığı |
| `STATE_PATH` | Durum dosyası (varsayılan `data/v2_state.json`) |
| `BINANCE_BASE` | Varsayılan `https://data-api.binance.vision` (api.binance.com bazı bölgelerde 451 döner) |

Döngü web sürecinin içinde çalışır. Bu yüzden gunicorn **tek worker** ile başlatılmalıdır (Procfile öyle ayarlı). Durum diske yazılır. Heroku gibi diski kalıcı olmayan platformlarda yeniden başlatmada sıfırlanır; kalıcı disk veya `STATE_PATH` için kalıcı bir yol gerekir.

`/v2/pause` acil durdurmadır: açık sanal pozisyonların hepsini kapatır ve yeni işlemi engeller.

### Geçmiş test

```
python -m quant.backtest <v2data klasörü> 2025-01-01 1
```

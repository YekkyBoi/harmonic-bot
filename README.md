# harmonic-bot

- `/webhook`: Harmonik formasyon sinyallerini Telegram'a iletir.
- `/v2`: Yekta Quant V2 **sanal** işlem paneli. Gerçek emir göndermez.

## Momentum-3 (sanal, yeni)

`quant/xsmom.py`. Her 7 günde bir: BTC günlük kapanışı 50 günlük ortalamasının üstündeyse son 28 günde en çok yükselen 3 pariteye eşit ağırlıkla girer, değilse tamamen nakitte kalır. Kaldıraç ve açığa satış yoktur.

**Seçim:** 22 aday kural (BTC trendi, çoklu parite trendi, kesitsel momentum; yalnızca alım ve alım/açığa satış) **yalnızca 2022-07 → 2024-12 verisiyle** Sharpe oranına göre sıralandı. 2025–2026 verisi seçimde kullanılmadı (`research/select_xsmom.py`).

**Bağımsız test (2025-01-01 → 2026-12-15, aynı dönemde BTC −%53):**

| Taraf başı maliyet | Getiri | Sharpe | Azami düşüş |
|---|---|---|---|
| %0,20 | +%121,2 | 0,94 | %41,7 |
| %0,40 (2 kat) | +%100,1 | 0,86 | %41,8 |
| %0,20, ZEC hariç | +%32,0 | – | %48,1 |

**Zayıf yönler:**
- %95 güven aralığı (14 günlük blok bootstrap) [−%52, +%913]. Sıfırı kapsıyor, yani kâr istatistiksel olarak kanıtlanmadı.
- Getirinin büyük kısmı ZEC'in Ekim 2025 yükselişinden geliyor.
- Parite listesi bugünün 30 likit paritesi. Bu, geçmişe uygulanınca hayatta kalma ve seçim yanlılığı yaratıyor (ZEC muhtemelen 2025 yükselişi sayesinde listede).
- Azami düşüş %42. Bu, %15 hedefinin çok üstünde.
- Model şu an nakitte, çünkü BTC 50 günlük ortalamasının altında.

```
python -m quant.xsmom_backtest <v2data klasörü> 2025-01-01 2026-12-15 0.002
```

Canlı sanal işlem aynı `targets()` fonksiyonunu kullanır. Komisyon %0,10, kayma %0,05 ve gerçek alış/satış fiyatı (bid/ask) uygulanır.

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
| `STATE_PATH`, `XSMOM_STATE_PATH` | Durum dosyaları (varsayılan `data/v2_state.json`, `data/xsmom_state.json`) |
| `BINANCE_BASE` | Varsayılan `https://data-api.binance.vision` (api.binance.com bazı bölgelerde 451 döner) |

Döngü web sürecinin içinde çalışır. Bu yüzden gunicorn **tek worker** ile başlatılmalıdır (Procfile öyle ayarlı). Durum diske yazılır. Heroku gibi diski kalıcı olmayan platformlarda yeniden başlatmada sıfırlanır; kalıcı disk veya `STATE_PATH` için kalıcı bir yol gerekir.

`/v2/pause` acil durdurmadır: iki sistemdeki açık sanal pozisyonların hepsini kapatır ve yeni işlemi engeller.

### Geçmiş test

```
python -m quant.backtest <v2data klasörü> 2025-01-01 1
```

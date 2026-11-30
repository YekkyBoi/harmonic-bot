# Essiloss hesabını ekleme (ikinci Tickmill MT5 hesabı)

"Essiloss Private House" grubunun **Ess-crypto-charts** ve **Ess-forex-charts** konularındaki işlemler, sahibinin
yeni Tickmill MT5 hesabında (`ess`) açılır. Grubun diğer konuları (Duyurular, Genel Sohbet...) okunmaz.

- 1R = 20 USD, günlük zarar freni yok, "açayım mı?" diye sormaz (Vantage gibi).
- Limit girişte emir konmaz; hesabın kendi fiyatı seviyeye gelince piyasa emriyle açılır.
- Essiloss sinyalleri yalnızca bu hesaba gider; KLAN sinyalleri bu hesaba gitmez.
- Arkadaşın grup kopyası (/grup) yalnızca KLAN grubunu kopyalar (`mirror_chats`); Essiloss kopyalanmaz.

## Sahibinin yapacakları

1. **İkinci Tickmill MT5 terminalini ayrı bir klasöre kurun.** Arkadaşınızın Tickmill terminali yerinde kalmalı.
   - Kurulum penceresinde "Settings / Ayarlar" ile klasörü değiştirin, örneğin `C:\Program Files\Tickmill MT5 Terminal 2`.
   - Klasör adında "Tickmill" geçmeli.
2. **Yeni terminali açın ve yeni hesabınızla giriş yapın.**
   - "Şifreyi kaydet" işaretli olsun.
   - Üst çubuktaki "Algo Trading" düğmesi yeşil olsun.
   - Araçlar > Seçenekler > Uzman Danışmanlar sekmesinde "Python API" geçen devre dışı bırakma kutusu işaretli olmasın.
3. **`.env` dosyasının sonuna şu satırları yazın** (Not Defteri'nde; şifre yalnızca buraya yazılır, sohbete yazılmaz):
   ```
   ESS_LOGIN=hesap numarası
   ESS_PASSWORD=şifre
   ESS_SERVER=MT5 giriş penceresindeki sunucu adı (içinde "Tickmill" geçer)
   ESS_CHAT=Essiloss grubunun numarası (-100 ile başlar)
   ```
   `ESS_CHAT` sunucudaki Claude tarafından bulunup yazılabilir: bot durdurulduktan sonra
   `.\venv\Scripts\python.exe -m copytrader chats` listesindeki "Essiloss Private House" satırının numarası.
   Bu komutu yalnızca bot kapalıyken çalıştırın.
4. **Botu her zamanki gibi güncelleyin.**
   - Güncelleme çıktısında `ess: Essiloss için Tickmill MT5 hesabı eklendi` satırı görünür.
   - Eksik bir şey varsa nedeni `Essiloss hesabı eklenmedi: ...` satırında yazar.
   - Terminal bulunamazsa güncellemeyi şu komutla tekrar çalıştırın:
     `python guncelle.py --ess-terminal "<terminal64.exe yolu>"`
5. **Bot açılınca `/durum` yazın.** `ess` ✅ görünmeli; konular arasında `ess-kripto` ve `ess-fx` olmalı.

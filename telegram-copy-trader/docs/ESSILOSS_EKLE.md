# Essiloss hesabını ekleme (ikinci Tickmill MT5 hesabı)

"Essiloss Private House" grubunun **Ess-crypto-charts** ve **Ess-forex-charts** konularındaki işlemler, sahibinin
yeni Tickmill MT5 hesabında (`ess`) açılır. Grubun diğer konuları (Duyurular, Genel Sohbet...) okunmaz.

- 1R = 20 USD, günlük zarar freni yok, "açayım mı?" diye sormaz (Vantage gibi).
- Limit girişte emir konmaz; hesabın kendi fiyatı seviyeye gelince piyasa emriyle açılır.
- Essiloss sinyalleri yalnızca bu hesaba gider; KLAN sinyalleri bu hesaba gitmez.
- Grup ikinci Telegram hesabınızla okunur; arkadaşın grup kopyası (/grup) yalnızca ana hesabın grubunu (KLAN) kopyalar.

## Sahibinin yapacakları

Essiloss grubu botun ana Telegram hesabında değil, sizin **ikinci Telegram hesabınızda**. Bot o grubu ikinci hesapla
okur (`telegram.extra_accounts`). Ana hesap ve KLAN eskisi gibi kalır.

1. **İkinci Tickmill MT5 terminalini ayrı bir klasöre kurun.** Arkadaşınızın Tickmill terminali yerinde kalmalı.
   - Kurulum penceresinde "Settings / Ayarlar" ile klasörü değiştirin, örneğin `C:\Program Files\Tickmill MT5 Terminal 2`.
   - Klasör adında "Tickmill" geçmeli.
2. **Yeni terminali açın ve yeni hesabınızla giriş yapın.**
   - "Şifreyi kaydet" işaretli olsun.
   - Üst çubuktaki "Algo Trading" düğmesi yeşil olsun.
   - Araçlar > Seçenekler > Uzman Danışmanlar sekmesinde "Python API" geçen devre dışı bırakma kutusu işaretli olmasın.
3. **Botu durdurun ve ikinci Telegram hesabıyla bir kez giriş yapın.** Bunu bot klasöründe kendi PowerShell
   pencerenizde yapın; telefon numarası, Telegram'dan gelen kod ve varsa iki adımlı doğrulama şifresi istenir:
   ```
   .\venv\Scripts\python.exe -m copytrader stop
   .\venv\Scripts\python.exe -m copytrader login --code --oturum data/telegram_essiloss
   ```
   - Ekrana çıkan uzun oturum metnini kimseyle paylaşmayın; gerekmez, oturum dosyası kaydedildi.
   - Grubun numarası için `.\venv\Scripts\python.exe -m copytrader chats --oturum data/telegram_essiloss` çalıştırın;
     "Essiloss Private House" satırındaki -100 ile başlayan numara.
4. **`.env` dosyasının sonuna şu satırları yazın** (Not Defteri'nde; şifre yalnızca buraya yazılır, sohbete yazılmaz):
   ```
   ESS_LOGIN=yeni Tickmill hesap numarası
   ESS_PASSWORD=şifre
   ESS_SERVER=MT5 giriş penceresindeki sunucu adı (içinde "Tickmill" geçer)
   ESS_CHAT=Essiloss grubunun numarası (-100 ile başlar)
   ```
5. **Botu her zamanki gibi güncelleyip başlatın.**
   - Güncelleme çıktısında `ess: Essiloss için Tickmill MT5 hesabı eklendi` satırı görünür.
   - Eksik bir şey varsa nedeni `Essiloss hesabı eklenmedi: ...` satırında yazar.
   - Terminal bulunamazsa güncellemeyi şu komutla tekrar çalıştırın:
     `python guncelle.py --ess-terminal "<terminal64.exe yolu>"`
6. **Bot açılınca `/durum` yazın.** `ess` ✅ görünmeli; konular arasında `ess-kripto` ve `ess-fx` olmalı.
   İkinci hesap bağlanamazsa bot size "'essiloss' Telegram hesabı bağlanamadı" diye yazar ve diğer gruplarla
   çalışmaya devam eder.

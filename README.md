# Akış

Node.js 20+ gerektirir. Kurulum paketi yoktur.

```powershell
node server.mjs
```

Tarayıcıda http://localhost:3000 adresini açın. Aynı yerel ağdaki kişiler sunucunun yerel IP adresi ve 3000 portuyla bağlanabilir. PORT ortam değişkeni portu değiştirir.

Mesajlar ve dosyalar yükleme tamamlandıktan 30 saniye sonra akıştan kaldırılır. Dosyalar sunucuda silinir. İndirilen kopyalar cihazlarda kalabilir. Büyük dosyalar için yeterli disk alanı gerekir. 20 GB sınırı dosya başınadır.

Bu sürüm tek ortak oda kullanır. Hesaplar, özel sohbetler, görüntülü arama ve internet üzerinden barındırma yapılandırması bulunmaz. Sunucu erişilebilir olan herkes odaya katılabilir.
## İnternetten ortak erişim

Projede Render için `render.yaml` bulunur. Render Web Service internetten erişilebilen bir adres sağlar. Projeyi bir Git deposuna koyup Render Blueprint üzerinden bağlayın. Yapılandırma ücretli Starter hizmeti ve 25 GB disk oluşturur. Ücretleri ve veri aktarım sınırlarını kurmadan önce inceleyin.

20 GB tek dosya yüklemeleri için sağlayıcının HTTP istek boyutu ve süre sınırlarını ayrıca doğrulayın. Eşzamanlı yüklemeler daha fazla disk gerektirir. Herkesin katılabildiği tek oda herkese açıktır. Silinme, daha önce indirilmiş kopyaları kapsamaz.

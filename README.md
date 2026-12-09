<div align="center">

# 📬 NotificationHub

**.NET 10 ile yazılmış, kurumsal ölçekte e-posta ve SMS bildirim platformu**

Notification API · Email Worker · SMS Worker · Şablon motoru · RabbitMQ / Kafka · Kademeli retry · Dead-letter queue · Transactional outbox · OpenTelemetry

[![ci](https://github.com/bareng500/notification-hub/actions/workflows/ci.yml/badge.svg)](https://github.com/bareng500/notification-hub/actions/workflows/ci.yml)
![.NET 10](https://img.shields.io/badge/.NET-10-512BD4)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-4.x-FF6600)
![Kafka](https://img.shields.io/badge/Kafka-4.x-231F20)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-14%2B-336791)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

</div>

---

## İçindekiler

1. [Nedir?](#nedir)
2. [Öne çıkan özellikler](#öne-çıkan-özellikler)
3. [Mimari](#mimari)
4. [Teslimat garantileri, retry ve dead-letter queue](#teslimat-garantileri-retry-ve-dead-letter-queue)
5. [Hangi uygulamalara entegre edilebilir?](#hangi-uygulamalara-entegre-edilebilir)
6. [Hangi servisleri kullanabilir?](#hangi-servisleri-kullanabilir)
7. [Hızlı başlangıç (Docker Compose)](#hızlı-başlangıç-docker-compose)
8. [API kullanımı](#api-kullanımı)
9. [Şablonlar](#şablonlar)
10. [Yapılandırma ve gizli bilgiler](#yapılandırma-ve-gizli-bilgiler)
11. [Üretime alma (Kubernetes, KEDA, migration)](#üretime-alma)
12. [Gözlemlenebilirlik](#gözlemlenebilirlik)
13. [Genişletme: yeni sağlayıcı / yeni kanal](#genişletme-yeni-sağlayıcı--yeni-kanal)
14. [Proje yapısı](#proje-yapısı)
15. [Yol haritası](#yol-haritası)

---

## Nedir?

NotificationHub, uygulamalarınızın **"bu kişiye şu bildirimi gönder"** demesini yeterli kılan merkezi bir bildirim servisidir.
Çağıran uygulama tek bir REST isteği atar; şablonun çözülmesi, kuyruklanması, doğru sağlayıcıya (SMTP, SendGrid, Netgsm, Twilio…)
iletilmesi, hata durumunda **yeniden denenmesi**, sağlayıcı çöktüğünde **yedek sağlayıcıya geçilmesi**, kurtarılamayan
mesajların **dead-letter queue**'ya alınması ve tüm sürecin **izlenmesi** NotificationHub'ın sorumluluğundadır.

```text
CRM / ERP / e-ticaret / mobil backend ──HTTP──▶ Notification API ──outbox──▶ RabbitMQ | Kafka ──▶ Email Worker ──▶ SMTP / SendGrid / Mailgun
                                                                                             └──▶ SMS Worker   ──▶ Netgsm / Twilio / Vonage
```

## Öne çıkan özellikler

| Alan | Özellik |
|---|---|
| **API** | REST + OpenAPI (Scalar UI), API anahtarı + scope tabanlı yetkilendirme, istemci başına rate limiting, RFC 9457 problem details (`errorCode` ile), `Idempotency-Key`, `X-Correlation-Id`, toplu gönderim (100'e kadar), ileri tarihli gönderim, iptal ve yeniden gönderim |
| **Güvenilirlik** | **Transactional outbox** (bildirim + kuyruk kaydı tek transaction'da, mesaj asla kaybolmaz), publisher confirms, idempotent tüketim, işleme kilidi (lease) ile **çift gönderim koruması** |
| **Retry** | Kademeli gecikmeli yeniden deneme (varsayılan **10sn → 1dk → 5dk → 30dk → 2sa**), geçici/kalıcı hata ayrımı, sağlayıcı bazında **circuit breaker** ve zaman aşımı |
| **Dead-letter** | Kanal başına DLQ (RabbitMQ) / DLT (Kafka), neden ve son hata başlıklarıyla; admin API'si ile **istatistik ve yeniden oynatma (replay)** |
| **Broker** | **RabbitMQ** (quorum queue, TTL tabanlı retry kuyrukları) veya **Kafka** (retry topic'leri, partition pause/seek) — tek ayarla seçilir |
| **Sağlayıcılar** | E-posta: **SMTP, SendGrid, Mailgun** · SMS: **Netgsm, Twilio, Vonage** · sıralı **fail-over zinciri** |
| **Şablonlar** | Scriban motoru, **versiyonlama** (tek aktif versiyon DB seviyesinde garanti), çoklu dil ve **dil geri düşüşü** (`de-AT → de → tr-TR → tr`), HTML'de otomatik encode, sandbox limitleri, önizleme |
| **Operasyon** | OpenTelemetry trace + metrik + log (OTLP), broker başlıklarıyla uçtan uca **W3C trace context**, `/health/live` ve `/health/ready`, graceful shutdown, Docker, Kubernetes, **KEDA** ile kuyruk derinliğine göre otomatik ölçekleme |
| **Uyumluluk** | Loglarda telefon numarası maskeleme, İYS ret kodlarının (Netgsm) kalıcı hata olarak işlenmesi, gönderici (sender) beyaz listesi |

## Mimari

```mermaid
flowchart LR
    subgraph Clients["İstemci uygulamalar"]
        CRM["CRM<br/>(Dynamics 365, Salesforce)"]
        ERP["ERP / e-ticaret"]
        APP["Web & mobil backend"]
        LC["Power Automate / Logic Apps / n8n"]
    end

    subgraph Hub["NotificationHub"]
        API["Notification API<br/>(ASP.NET Core)"]
        DB[("PostgreSQL<br/>notifications · templates<br/>outbox · attempts")]
        RELAY["Outbox Relay<br/>(FOR UPDATE SKIP LOCKED)"]
        EW["Email Worker"]
        SW["SMS Worker"]
    end

    subgraph Broker["RabbitMQ veya Kafka"]
        QE["notifications.email"]
        QS["notifications.sms"]
        RQ["retry kuyrukları<br/>10s · 1m · 5m · 30m · 2h"]
        DLQ["dead-letter<br/>.dlq / .dlt"]
    end

    subgraph Providers["Sağlayıcılar"]
        SMTP["SMTP · SendGrid · Mailgun"]
        SMS["Netgsm · Twilio · Vonage"]
    end

    CRM & ERP & APP & LC -->|"REST + X-Api-Key"| API
    API -->|"tek transaction"| DB
    DB --> RELAY
    RELAY -->|"publisher confirm"| QE & QS
    QE --> EW
    QS --> SW
    EW & SW -->|"geçici hata"| RQ
    RQ -->|"süre dolunca"| QE & QS
    EW & SW -->|"kalıcı hata / deneme bitti"| DLQ
    EW --> SMTP
    SW --> SMS
    EW & SW -->|"durum + deneme kaydı"| DB
```

**Akış:**

1. İstemci `POST /api/v1/notifications` çağırır. API isteği doğrular, şablonu çözer ve **render ederek doğrular** (hatalı veri daha kuyruğa girmeden `400` döner).
2. `notifications` satırı ve `outbox_messages` satırı **aynı transaction'da** yazılır → API `202 Accepted` döner.
3. **Outbox Relay** bekleyen kayıtları `FOR UPDATE SKIP LOCKED` ile alır (çoklu API replikası güvenle çalışır), broker'a publisher confirm ile yayınlar. İleri tarihli bildirimler `available_at` zamanı gelince yayınlanır.
4. Kanal worker'ı mesajı alır, bildirimi veritabanında **atomik olarak sahiplenir** (lease), şablonu render eder ve sağlayıcı zincirine gönderir.
5. Sonuç: **Sent** · geçici hatada **Retrying** (gecikmeli kuyruğa) · kalıcı hatada veya deneme hakkı bitince **DeadLettered**. Her deneme `delivery_attempts` tablosuna yazılır.

**Bildirim durumları:** `Scheduled → Accepted → Queued → Processing → Sent`
&nbsp;&nbsp;&nbsp;&nbsp;yan yollar: `Retrying` (tekrar `Processing`'e döner) · `DeadLettered` · `Cancelled`

## Teslimat garantileri, retry ve dead-letter queue

### Garantiler

- **At-least-once teslim, pratikte exactly-once gönderim.** Broker seviyesinde at-least-once; worker tarafında
  - zaten `Sent` olan bildirim tekrar gelirse **gönderilmeden onaylanır**,
  - başka bir worker'ın kilidi (lease) altındaki bildirim **atlanır**,
  - mesaj ancak sonraki adım (retry/DLQ yayını) broker tarafından onaylandıktan **sonra** ack'lenir.
- **Mesaj kaybı yok:** API hiçbir zaman doğrudan broker'a yazmaz; broker erişilemezse kayıtlar outbox'ta bekler ve üstel geri çekilme ile yeniden yayınlanır.

### Hata sınıflandırması

| Durum | Örnek | Davranış |
|---|---|---|
| **Geçici (transient)** | Zaman aşımı, HTTP 408/425/429/5xx, SMTP 4xx, sağlayıcı kimlik doğrulama hatası (401/403), Netgsm 30/40/80/85 | Önce zincirdeki **sonraki sağlayıcı** denenir; hepsi başarısızsa **gecikmeli retry** |
| **Kalıcı (permanent)** | Geçersiz alıcı, SMTP 550 (alıcı reddi), Twilio 21211/21610/21614, Netgsm İYS reddi (50/51), Vonage 7/29 | Retry yapılmaz, **doğrudan DLQ** |

Her sağlayıcının kendi **circuit breaker**'ı vardır: hata oranı eşiği aşılınca sağlayıcı bir süre devre dışı kalır ve trafik otomatik olarak yedeğe akar.

### RabbitMQ topolojisi

```text
Exchange  notifications        (direct)  ──email──▶  notifications.email        (quorum, x-delivery-limit)
                                         ──sms────▶  notifications.sms
Exchange  notifications.retry  (direct)  ──email.retry.10s──▶ notifications.email.retry.10s   (TTL 10s, DLX → notifications)
                                         ──email.retry.60s──▶ notifications.email.retry.60s   (TTL 60s, ...)
                                         ...                  ...retry.300s / 1800s / 7200s
Exchange  notifications.dlx    (direct)  ──email──▶  notifications.email.dlq
                                         ──sms────▶  notifications.sms.dlq
```

Her gecikme için **ayrı retry kuyruğu** kullanılır; böylece TTL kuyruklarındaki klasik *head-of-line blocking* sorunu oluşmaz.
Quorum queue'nun `x-delivery-limit` değeri, uygulamanın kendisi çökse bile "zehirli mesaj" döngüsünü sınırlar.

### Kafka topolojisi

```text
notifications.email            ana topic
notifications.email.retry.10s  ... .retry.60s / .300s / .1800s / .7200s   (x-not-before başlığı)
notifications.email.dlt        dead-letter topic (varsayılan saklama: 30 gün)
```

Retry topic tüketicisi, zamanı gelmemiş kayıtta **thread uyutmaz**; partition'ı `pause` + `seek` ile bekletir
(`max.poll.interval.ms` aşılmaz, rebalance tetiklenmez). Offset'ler yalnızca mesaj sonuçlandıktan sonra saklanır.

### DLQ yönetimi

```bash
# Kanal başına DLQ'daki mesaj sayısı
curl -H "X-Api-Key: $NOTIFY_ADMIN_KEY" http://localhost:8080/api/v1/admin/dead-letters

# Sorun giderildikten sonra (ör. sağlayıcı anahtarı yenilendi) e-posta DLQ'sundan 100 mesajı yeniden oynat
curl -X POST -H "X-Api-Key: $NOTIFY_ADMIN_KEY" \
  "http://localhost:8080/api/v1/admin/dead-letters/email/replay?max=100"
```

Tek bir bildirimi yeniden göndermek için: `POST /api/v1/notifications/{id}/resend`.

---

## Hangi uygulamalara entegre edilebilir?

NotificationHub **dil ve platformdan bağımsız** bir REST API sunar. HTTP isteği atabilen her sistem entegre olabilir;
`Idempotency-Key` sayesinde çağıran taraf ağ hatasında isteği **güvenle tekrarlayabilir** (çift bildirim oluşmaz).

> Not: Bildirimler her zaman **API üzerinden** gönderilmelidir. Kuyruğa doğrudan mesaj bırakmak desteklenmez,
> çünkü durum takibi, idempotency ve outbox garantileri veritabanı kaydına dayanır.

### CRM sistemleri

| Uygulama | Entegrasyon yolu | Örnek senaryolar |
|---|---|---|
| **Microsoft Dynamics 365 / Power Platform** | Power Automate *HTTP* eylemi, Dataverse plug-in'i (C# `HttpClient`), Azure Function, Custom Connector (OpenAPI dosyası `/openapi/v1.json` üzerinden içe aktarılabilir) | Fırsat kazanıldı e-postası, servis talebi (case) açıldı/kapandı SMS'i, randevu hatırlatma, kampanya tetiklemeleri |
| **Salesforce** | Flow *HTTP Callout*, Apex callout (Named Credential ile anahtar saklama), Platform Event → middleware | Lead atama bildirimi, sözleşme yenileme hatırlatması |
| **HubSpot / Zoho CRM / Pipedrive** | Workflow webhook eylemi (gerekirse küçük bir dönüştürücü fonksiyonla) | Form dolduran adaya karşılama, satış temsilcisine SMS |

### ERP ve iş uygulamaları

| Uygulama | Entegrasyon yolu | Örnek senaryolar |
|---|---|---|
| **SAP S/4HANA / SAP BTP** | Integration Suite (CPI) iFlow → REST | Satın alma onayı, fatura kesildi, stok kritik seviyede |
| **Dynamics 365 Business Central / F&O** | Power Automate, AL `HttpClient`, Business Events | Sipariş onayı, ödeme hatırlatma |
| **Logo, Netsis, Mikro, Nebim vb. yerli ERP'ler** | Tetikleyici/servis katmanından REST çağrısı veya ara entegrasyon servisi | E-fatura/e-arşiv bilgilendirme, cari ekstre, tahsilat hatırlatma |

### E-ticaret

| Uygulama | Entegrasyon yolu | Örnek senaryolar |
|---|---|---|
| **Shopify, WooCommerce, Magento / Adobe Commerce** | Webhook → küçük adaptör (Azure Function / Lambda) → NotificationHub | Sipariş alındı, kargoya verildi (hazır `order-shipped` SMS şablonu), terk edilmiş sepet |
| **ikas, Ticimax, T-Soft, IdeaSoft** | Platform webhook'ları veya sipariş servisinizden REST | Sipariş durum SMS'leri, iade süreci |
| **Kendi e-ticaret backend'iniz** | Doğrudan REST (her dilde) | OTP ile giriş, fiyat düştü / stok geldi bildirimi |

### Finans, bankacılık, sigorta

- **OTP / 2FA**: hazır `otp` SMS şablonu, idempotency ile tekrar korumalı, kısa retry gecikmeleri ayarlanabilir.
- İşlem bildirimleri (para transferi, kart harcaması), poliçe yenileme, ödeme günü hatırlatmaları.
- Tüm denemelerin `delivery_attempts` tablosunda tutulması **denetim (audit) izi** sağlar.

### Kimlik ve güvenlik sistemleri

- **Keycloak, Duende IdentityServer, ASP.NET Core Identity, Azure AD B2C (custom policy REST çağrısı)**:
  hesap doğrulama, şifre sıfırlama (hazır `password-reset` şablonu), yeni cihazdan giriş uyarısı.

### İK, destek ve iç süreçler

- **İK (Workday, SAP SuccessFactors, BambooHR, kurum içi İK portalı)**: işe alım/onboarding e-postaları, izin onayı, bordro bilgilendirmesi.
- **Yardım masası (Zendesk, Freshdesk, Jira Service Management, ServiceNow)**: otomasyon/webhook ile talep güncellemesi SMS'i.
- **Onay akışları ve SharePoint**: Power Automate üzerinden onay bekleyen kayıt bildirimi.

### Düşük kod / otomasyon platformları

**Power Automate, Azure Logic Apps, n8n, Zapier, Make, Node-RED** — hepsinde standart *HTTP* adımı yeterlidir:
`POST`, `X-Api-Key` başlığı ve JSON gövde. OpenAPI tanımı sayesinde Power Platform'da **Custom Connector** olarak da eklenebilir.

### İzleme, IoT ve olay tabanlı sistemler

- **Alarm sistemleri** (Grafana Alerting, Prometheus Alertmanager, Azure Monitor Action Group, Zabbix): webhook → adaptör → nöbetçi ekibe SMS.
- **IoT** (Azure IoT Hub, AWS IoT Core, MQTT broker'ları): kural motoru → Function → eşik aşıldı bildirimi.
- **Mikroservisler**: kendi olay akışınızı (Service Bus, Kafka, RabbitMQ) dinleyen ince bir servisle API'yi çağırarak.

### Örnek: her dilden çağrı

<details>
<summary><b>C# (HttpClient)</b></summary>

```csharp
using var http = new HttpClient { BaseAddress = new Uri("https://notify.example.com/") };
http.DefaultRequestHeaders.Add("X-Api-Key", Environment.GetEnvironmentVariable("NOTIFY_API_KEY"));

using var request = new HttpRequestMessage(HttpMethod.Post, "api/v1/notifications")
{
    Content = JsonContent.Create(new
    {
        channel = "email",
        recipient = new { address = "kullanici@example.com", name = "Ayşe" },
        templateKey = "welcome",
        locale = "tr-TR",
        data = new { name = "Ayşe", product = "Acme CRM", login_url = "https://app.example.com/login" }
    })
};
request.Headers.Add("Idempotency-Key", $"welcome-{userId}");

var response = await http.SendAsync(request);
response.EnsureSuccessStatusCode(); // 202 Accepted (ya da aynı anahtarla tekrar ise 200 OK)
```
</details>

<details>
<summary><b>Node.js / TypeScript</b></summary>

```ts
await fetch("https://notify.example.com/api/v1/notifications", {
  method: "POST",
  headers: {
    "Content-Type": "application/json",
    "X-Api-Key": process.env.NOTIFY_API_KEY!,
    "Idempotency-Key": `order-shipped-${order.id}`,
  },
  body: JSON.stringify({
    channel: "sms",
    recipient: { address: customer.phoneE164 },
    templateKey: "order-shipped",
    data: { name: customer.firstName, order_no: order.number, tracking_url: order.trackingUrl },
  }),
});
```
</details>

<details>
<summary><b>Python</b></summary>

```python
import os, requests

requests.post(
    "https://notify.example.com/api/v1/notifications",
    headers={"X-Api-Key": os.environ["NOTIFY_API_KEY"], "Idempotency-Key": f"otp-{session_id}"},
    json={
        "channel": "sms",
        "recipient": {"address": phone_e164},
        "templateKey": "otp",
        "data": {"code": otp_code, "expires_in_minutes": 3},
    },
    timeout=10,
).raise_for_status()
```
</details>

<details>
<summary><b>Power Automate / Logic Apps (HTTP eylemi)</b></summary>

| Alan | Değer |
|---|---|
| Method | `POST` |
| URI | `https://notify.example.com/api/v1/notifications` |
| Headers | `X-Api-Key`: *(Key Vault bağlantısından)*, `Idempotency-Key`: `@{triggerOutputs()?['body/opportunityid']}` |
| Body | `{"channel":"email","recipient":{"address":"@{...emailaddress1}"},"templateKey":"welcome","data":{...}}` |
</details>

---

## Hangi servisleri kullanabilir?

### E-posta sağlayıcıları

| Servis | Nasıl | Not |
|---|---|---|
| **Microsoft 365 / Exchange Online** | `Smtp` sağlayıcısı (`smtp.office365.com:587`, StartTls) | Kurumsal posta kutusundan gönderim |
| **Google Workspace / Gmail** | `Smtp` (`smtp.gmail.com:587`) | Uygulama şifresi veya SMTP relay |
| **Amazon SES** | `Smtp` (SES SMTP uç noktası) | Yüksek hacim, düşük maliyet |
| **Azure Communication Services Email** | `Smtp` (ACS SMTP) | Azure yerel çözüm |
| **SendGrid (Twilio)** | `SendGrid` sağlayıcısı (v3 Mail Send API) | `X-Message-Id` takip numarası olarak saklanır |
| **Mailgun** | `Mailgun` sağlayıcısı (EU için `BaseUrl: https://api.eu.mailgun.net/`) | |
| **Brevo, Postmark, Mailjet, SparkPost, Yandex 360, kurum içi Postfix/Exchange** | `Smtp` sağlayıcısı | SMTP destekleyen her servis |
| **Mailpit / MailHog / smtp4dev** | `Smtp` (geliştirme) | Compose dosyasında Mailpit hazır |

### SMS sağlayıcıları

| Servis | Nasıl | Not |
|---|---|---|
| **Netgsm** | `Netgsm` sağlayıcısı (XML API) | Türkiye; kayıtlı başlık (originator), İYS ret kodları kalıcı hata |
| **Twilio** | `Twilio` sağlayıcısı (Programmable Messaging) | Messaging Service SID ve durum webhook'u desteklenir |
| **Vonage (Nexmo)** | `Vonage` sağlayıcısı (SMS API) | Unicode (Türkçe karakter) otomatik algılanır |
| **İleti Merkezi, Mutlucell, Verimor, JetSMS, Infobip, Sinch, Bird, AWS SNS, Azure Communication Services SMS** | `IDeliveryProvider<SmsMessage>` ile ~50 satırlık yeni sağlayıcı | Bkz. [Genişletme](#genişletme-yeni-sağlayıcı--yeni-kanal) |

Sağlayıcılar **zincir** olarak tanımlanır; ilk sağlayıcı geçici hata verirse sıradaki denenir:

```json
"Sms":   { "Chain": { "Providers": [ "Netgsm", "Twilio" ] } },
"Email": { "Chain": { "Providers": [ "SendGrid", "Smtp" ] } }
```

### Mesaj kuyruğu (broker)

| Servis | `Messaging:Transport` | Not |
|---|---|---|
| **RabbitMQ 3.13+ / 4.x** (kendi sunucunuz, Kubernetes operatörü) | `RabbitMq` | Quorum queue önerilir (varsayılan) |
| **CloudAMQP, Amazon MQ for RabbitMQ** | `RabbitMq` | `UseTls: true`, port 5671 |
| **Apache Kafka 3.x/4.x** (kendi sunucunuz, Strimzi) | `Kafka` | Topic'ler otomatik oluşturulabilir |
| **Confluent Cloud, Amazon MSK, Aiven** | `Kafka` | `SecurityProtocol: SaslSsl`, `SaslMechanism: Plain/ScramSha512` |
| **Azure Event Hubs (Kafka uç noktası)** | `Kafka` | Standard katman ve üzeri; topic'leri (event hub) önceden oluşturup `AutoCreateTopics: false` yapın |
| **Redpanda** | `Kafka` | Kafka API uyumlu |

### Veritabanı

**PostgreSQL 14+**: kendi sunucunuz, **Azure Database for PostgreSQL Flexible Server**, **Amazon RDS / Aurora PostgreSQL**,
**Google Cloud SQL**, Supabase, Neon. (Outbox `FOR UPDATE SKIP LOCKED` ve `jsonb` kullanır.)

### Gözlemlenebilirlik (OpenTelemetry / OTLP)

**Jaeger**, **Grafana** (Tempo / Loki / Mimir, Grafana Alloy veya OTel Collector ile), **Prometheus** (Collector üzerinden),
**Azure Monitor / Application Insights**, **Datadog**, **New Relic**, **Elastic APM**, **Dynatrace**, **Honeycomb**, **Seq**.
Yalnızca `OTEL_EXPORTER_OTLP_ENDPOINT` ortam değişkenini ayarlamak yeterlidir.

### Gizli bilgi yönetimi

**Azure Key Vault**, **AWS Secrets Manager**, **Google Secret Manager**, **HashiCorp Vault**, Kubernetes **External Secrets Operator**,
geliştirmede **dotnet user-secrets**. Tüm ayarlar standart .NET yapılandırması olduğundan ortam değişkeni veya herhangi bir
`IConfiguration` kaynağı ile verilebilir.

### Barındırma

**Docker / Docker Compose**, **Kubernetes** (AKS, EKS, GKE, OpenShift, Rancher), **Azure Container Apps** (KEDA yerleşik),
**AWS ECS / Fargate**, Linux veya Windows sanal makineler (systemd / Windows Service).

---

## Hızlı başlangıç (Docker Compose)

Gereksinimler: Docker Desktop (veya Docker Engine + Compose v2).

```bash
git clone https://github.com/bareng500/notification-hub.git
cd notification-hub

# 1) Ortam dosyasını oluşturun ve CHANGE_ME değerlerini kendi değerlerinizle değiştirin (dosya git'e girmez)
cp deploy/compose.env.example deploy/compose.env

# 2) Tüm yığını başlatın: PostgreSQL, RabbitMQ, Mailpit, Jaeger, API, Email Worker, SMS Worker
docker compose -f deploy/docker-compose.yml --env-file deploy/compose.env up -d --build
```

| Adres | Ne |
|---|---|
| http://localhost:8080/scalar/v1 | API dokümantasyonu (Scalar) |
| http://localhost:8025 | Mailpit — gönderilen e-postaları görün |
| http://localhost:15672 | RabbitMQ yönetim paneli (kuyruklar, DLQ'lar) |
| http://localhost:16686 | Jaeger — API'den sağlayıcıya uçtan uca trace |

Yerel ortamda SMS worker'ı `Log` sağlayıcısını kullanır: SMS gönderilmez, **maskelenmiş** alıcı ile loglanır.

**Kafka ile çalıştırmak için** `deploy/compose.env` içinde `MESSAGING_TRANSPORT=Kafka` yapıp komuta `--profile kafka` ekleyin.

### Docker'sız geliştirme

```bash
# .NET 10 SDK gerekir. Bağlantı bilgilerini koda/appsettings'e değil user-secrets'a yazın:
dotnet user-secrets set "ConnectionStrings:Notifications" "<npgsql-baglanti-cumlesi>" --project src/NotificationHub.Api
dotnet user-secrets set "Messaging:RabbitMq:UserName" "<kullanici>" --project src/NotificationHub.Api
dotnet user-secrets set "Messaging:RabbitMq:Password" "<parola>" --project src/NotificationHub.Api
dotnet user-secrets set "Authentication:ApiKeys:0:ClientId" "dev" --project src/NotificationHub.Api
dotnet user-secrets set "Authentication:ApiKeys:0:Key" "<gelistirme-anahtari>" --project src/NotificationHub.Api
dotnet user-secrets set "Authentication:ApiKeys:0:Scopes:0" "notifications:send" --project src/NotificationHub.Api
# (aynı bağlantı ayarlarını Workers.Email ve Workers.Sms projeleri için de verin)

dotnet run --project src/NotificationHub.Api            # http://localhost:5080
dotnet run --project src/NotificationHub.Workers.Email  # http://localhost:5081
dotnet run --project src/NotificationHub.Workers.Sms    # http://localhost:5082
```

---

## API kullanımı

Tüm isteklerde `X-Api-Key` başlığı gerekir. Anahtarlar **scope** taşır:

| Scope | İzin verdiği uçlar |
|---|---|
| `notifications:send` | Bildirim gönderme, toplu gönderim, iptal, yeniden gönderim |
| `notifications:read` | Bildirim sorgulama ve arama (yalnızca kendi istemcisinin kayıtları) |
| `templates:manage` | Şablon oluşturma, versiyon aktifleştirme, önizleme |
| `admin` | DLQ istatistikleri ve replay, tüm istemcilerin kayıtlarını görme |

### Uç noktalar

| Metot | Yol | Açıklama |
|---|---|---|
| `POST` | `/api/v1/notifications` | Tekil bildirim (şablonlu veya satır içi içerik) → `202 Accepted` |
| `POST` | `/api/v1/notifications/batch` | En fazla 100 bildirim; her öğe için ayrı sonuç |
| `GET` | `/api/v1/notifications/{id}` | Durum, sağlayıcı, sağlayıcı mesaj no, tüm denemeler |
| `GET` | `/api/v1/notifications?status=&channel=&recipient=&correlationId=&from=&to=&page=&pageSize=` | Arama |
| `POST` | `/api/v1/notifications/{id}/cancel` | `Scheduled`, `Accepted`, `Queued` veya `Retrying` durumundaki bildirimi iptal → `204` |
| `POST` | `/api/v1/notifications/{id}/resend` | `DeadLettered` durumundaki bildirimi yeniden kuyruğa al → `202` |
| `GET` | `/api/v1/templates` · `/api/v1/templates/{id}` | Şablon listesi / detayı |
| `POST` | `/api/v1/templates` | Yeni şablon veya mevcut anahtar için **yeni versiyon** |
| `POST` | `/api/v1/templates/{id}/activate` | Bir versiyonu aktif yap (geri alma = eski versiyonu aktifleştirme) |
| `POST` | `/api/v1/templates/preview` | Örnek veriyle render önizlemesi |
| `GET` | `/api/v1/admin/dead-letters` | Kanal başına DLQ mesaj sayısı |
| `POST` | `/api/v1/admin/dead-letters/{channel}/replay?max=` | DLQ'dan yeniden oynatma |
| `GET` | `/health/live` · `/health/ready` | Liveness / readiness (DB + broker) |

### Şablonlu e-posta

```http
POST /api/v1/notifications
X-Api-Key: <anahtar>
Idempotency-Key: welcome-7f3c2a
X-Correlation-Id: signup-flow-7f3c2a
Content-Type: application/json

{
  "channel": "email",
  "recipient": { "address": "kullanici@example.com", "name": "Ayşe" },
  "templateKey": "welcome",
  "locale": "tr-TR",
  "data": { "name": "Ayşe", "product": "Acme CRM", "login_url": "https://app.example.com/login" },
  "metadata": { "source": "dynamics365", "entity": "contact" }
}
```

```json
HTTP/1.1 202 Accepted
Location: /api/v1/notifications/0193d6a8-...

{
  "id": "0193d6a8-...",
  "status": "Accepted",
  "channel": "email",
  "templateKey": "welcome",
  "templateVersion": 1,
  "locale": "tr-TR",
  "createdAt": "2026-12-09T10:15:03Z",
  "scheduledAt": null,
  "idempotentReplay": false
}
```

### OTP SMS (ileri tarih ve gönderici örneğiyle)

```json
{
  "channel": "sms",
  "recipient": { "address": "+905XXXXXXXXX" },
  "templateKey": "otp",
  "data": { "code": "4821", "expires_in_minutes": 3 }
}
```

```json
{
  "channel": "sms",
  "recipient": { "address": "+905XXXXXXXXX" },
  "content": { "body": "Yarınki randevunuz saat 10:30'dadır." },
  "sender": "ACMECLINIC",
  "scheduledAt": "2026-12-10T07:00:00Z"
}
```

> `sender` yalnızca `Sms:AllowedSenders` (e-postada `Email:AllowedSenderDomains`) listesindeyse kabul edilir.

### Hata formatı (RFC 9457)

```json
{
  "type": "https://httpstatuses.io/422",
  "title": "Template not found",
  "status": 422,
  "detail": "No active 'Email' template with key 'welcom' exists for locale 'tr-TR' (or its fallbacks).",
  "instance": "/api/v1/notifications",
  "errorCode": "template_not_found",
  "correlationId": "signup-flow-7f3c2a"
}
```

| HTTP | `errorCode` örnekleri |
|---|---|
| `400` | Doğrulama hataları (standart `ValidationProblemDetails`, alan bazında `errors`), `malformed_json`, `bad_request` |
| `404` | `notification_not_found`, `template_not_found` (versiyon id ile) |
| `409` | `invalid_notification_state` (ör. gönderilmiş bildirimi iptal) |
| `422` | `template_not_found`, `template_invalid`, `template_render_failed` |
| `429` | Rate limit aşıldı (`Retry-After` başlığı ile) |

---

## Şablonlar

- Motor: **[Scriban](https://github.com/scriban/scriban)** — `{{ name }}`, `{{ if vip }}...{{ end }}`, `{{ for item in items }}...{{ end }}`, `{{ amount | math.format "N2" }}`.
- **Strict mod:** şablonda olup veride olmayan değişken render hatasıdır; bu kontrol istek anında yapılır, hatalı istek kuyruğa girmez.
- **Güvenlik:** HTML gövdesine giren tüm değerler otomatik HTML-encode edilir; döngü/özyineleme/çıktı boyutu sandbox limitleriyle sınırlıdır. Satır içi (`content`) gönderimler asla şablon olarak çalıştırılmaz.
- **Versiyonlama:** aynı `key + channel + locale` için yeni şablon oluşturmak yeni versiyon üretir; aynı anda yalnızca bir versiyon aktiftir (veritabanında partial unique index ile garanti). Bildirim, render edildiği **versiyon numarasını** saklar.
- **Dil geri düşüşü:** `de-AT → de → tr-TR → tr` (son iki adım `Notifications:DefaultLocale`).
- Geliştirme ortamında örnek şablonlar yüklenir: `welcome` (tr-TR, en-US), `password-reset`, `otp` (tr-TR, en-US), `order-shipped`.

```json
POST /api/v1/templates
{
  "key": "invoice-issued",
  "channel": "email",
  "locale": "tr-TR",
  "subject": "{{ invoice_no }} numaralı faturanız oluşturuldu",
  "textBody": "Sayın {{ name }}, {{ amount }} TL tutarlı faturanız ektedir.",
  "htmlBody": "<p>Sayın <b>{{ name }}</b>, <b>{{ amount }} TL</b> tutarlı faturanız oluşturuldu.</p>",
  "description": "ERP fatura bildirimi",
  "activate": true
}
```

---

## Yapılandırma ve gizli bilgiler

> ⚠️ **Parola, API anahtarı ve bağlantı cümlelerini asla `appsettings.json` dosyasına veya Git'e yazmayın.**
> Geliştirmede `dotnet user-secrets`, sunucuda **ortam değişkenleri**, üretimde **Azure Key Vault / AWS Secrets Manager / Vault** kullanın.
> Ortam değişkeni adı = yapılandırma anahtarı, `:` yerine `__` (ör. `Messaging__RabbitMq__Password`).

| Anahtar | Varsayılan | Açıklama |
|---|---|---|
| `ConnectionStrings:Notifications` | — (**zorunlu, gizli**) | PostgreSQL bağlantısı |
| `Messaging:Transport` | `RabbitMq` | `RabbitMq` veya `Kafka` |
| `Messaging:Retry:Delays` | `10s, 1m, 5m, 30m, 2h` | Retry gecikmeleri; toplam deneme = gecikme sayısı + 1 |
| `Messaging:RabbitMq:HostName / Port / VirtualHost / UseTls` | `localhost / 5672 / "/" / false` | |
| `Messaging:RabbitMq:UserName / Password` | — (**gizli**) | |
| `Messaging:RabbitMq:PrefetchCount / ConsumerConcurrency` | `32 / 8` | Worker başına paralellik |
| `Messaging:RabbitMq:UseQuorumQueues / DeliveryLimit` | `true / 10` | |
| `Messaging:Kafka:BootstrapServers / Partitions / ReplicationFactor` | `localhost:9092 / 6 / 1` | |
| `Messaging:Kafka:SecurityProtocol / SaslMechanism / SaslUsername / SaslPassword` | — | Yönetilen Kafka için (**parola gizli**) |
| `Outbox:BatchSize / PollingInterval / RetentionPeriod` | `100 / 500ms / 7 gün` | |
| `Database:EnsureCreated / SeedSampleTemplates` | `false / false` | Yalnızca geliştirme için `true` |
| `Authentication:ApiKeys[n]:ClientId / KeyHash / Scopes` | — | Üretimde düz anahtar yerine **SHA-256 hex** (`KeyHash`) |
| `RateLimiting:PermitLimit / Window` | `600 / 1dk` | İstemci başına |
| `Notifications:DefaultLocale / MaxBatchSize / MaxScheduleAhead` | `tr-TR / 100 / 30 gün` | |
| `Email:FromAddress / FromName / AllowedSenderDomains / Chain:Providers` | | |
| `Email:Smtp:*`, `Email:SendGrid:ApiKey`, `Email:Mailgun:Domain / ApiKey` | | Anahtarlar **gizli** |
| `Sms:DefaultSender / AllowedSenders / MaxLength / Chain:Providers` | `NOTIFY / [] / 1600 / [Log]` | |
| `Sms:Netgsm:UserCode / Password / MessageHeader` | | Parola **gizli** |
| `Sms:Twilio:AccountSid / AuthToken / MessagingServiceSid / StatusCallbackUrl` | | Token **gizli** |
| `Sms:Vonage:ApiKey / ApiSecret` | | Secret **gizli** |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | Ayarlanırsa trace/metrik/log OTLP ile gönderilir |

API anahtarının hash'ini üretmek için:

```bash
printf '%s' "$NOTIFY_API_KEY" | sha256sum | cut -d' ' -f1
```

```powershell
[Convert]::ToHexString([Security.Cryptography.SHA256]::HashData([Text.Encoding]::UTF8.GetBytes($env:NOTIFY_API_KEY)))
```

---

## Üretime alma

### Docker imajları

Tek `Dockerfile` üç servisi de üretir (non-root kullanıcı, port 8080):

```bash
docker build --build-arg PROJECT=NotificationHub.Api           -t notification-hub-api .
docker build --build-arg PROJECT=NotificationHub.Workers.Email -t notification-hub-email-worker .
docker build --build-arg PROJECT=NotificationHub.Workers.Sms   -t notification-hub-sms-worker .
```

`main` dalına her push'ta GitHub Actions imajları `ghcr.io/bareng500/notification-hub-*` adresine yayınlar.

### Kubernetes

`deploy/k8s` klasörü Kustomize ile hazırdır: Namespace (restricted Pod Security), ConfigMap, API Deployment + Service + HPA + PDB,
worker Deployment'ları + PDB, **KEDA ScaledObject**'leri (kuyruk derinliğine göre 1→20 replika).
Tüm pod'lar read-only root filesystem, `drop: ALL` capability ve `RuntimeDefault` seccomp ile çalışır.

```bash
kubectl apply -k deploy/k8s
```

#### Kubernetes secret anahtarları

Pod'lar `notification-hub-secrets` adlı Secret'ı ortam değişkeni olarak okur. Değerleri **Git'e koymayın**;
External Secrets Operator veya Key Vault / Secrets Manager CSI sürücüsüyle sağlayın. Gerekli anahtarlar:

| Anahtar | Kullanan |
|---|---|
| `ConnectionStrings__Notifications` | API, worker'lar |
| `Messaging__RabbitMq__UserName`, `Messaging__RabbitMq__Password` | API, worker'lar |
| `KEDA_RABBITMQ_HOST` (AMQP URI) | KEDA TriggerAuthentication |
| `Authentication__ApiKeys__<n>__ClientId`, `__KeyHash`, `__Scopes__<m>` | API |
| `Email__SendGrid__ApiKey`, `Email__Mailgun__ApiKey`, `Email__Smtp__UserName`, `Email__Smtp__Password` | Email worker (kullandığınız sağlayıcılar) |
| `Sms__Netgsm__UserCode`, `Sms__Netgsm__Password`, `Sms__Twilio__AccountSid`, `Sms__Twilio__AuthToken`, `Sms__Vonage__ApiKey`, `Sms__Vonage__ApiSecret` | SMS worker (kullandığınız sağlayıcılar) |

### Veritabanı şeması (EF Core migrations)

Geliştirmede `Database:EnsureCreated=true` şemayı otomatik kurar. Üretimde migration kullanın:

```bash
dotnet tool install --global dotnet-ef
dotnet ef migrations add InitialCreate -p src/NotificationHub.Infrastructure -s src/NotificationHub.Api -o Persistence/Migrations
dotnet ef migrations script --idempotent -p src/NotificationHub.Infrastructure -s src/NotificationHub.Api -o deploy/sql/schema.sql
```

### Kapasite ve ölçekleme ipuçları

- **API** durumsuzdur; yatay ölçeklenir. Outbox relay her replikada çalışabilir (`SKIP LOCKED` çakışmayı önler).
- **Worker** paralelliği = replika × `ConsumerConcurrency` (RabbitMQ) veya replika × `ConsumerInstances` (Kafka, en fazla partition sayısı kadar).
- Sağlayıcı limitlerine (ör. SMS saniye başı kota) göre `ConsumerConcurrency` değerini ayarlayın; aşımda gelen 429 yanıtları zaten geçici hata olarak geri çekilir.
- RabbitMQ'da DLQ derinliğine, Kafka'da `.dlt` topic'ine **alarm** kurun.

---

## Gözlemlenebilirlik

| Sinyal | İçerik |
|---|---|
| **Trace** | API isteği → outbox → broker → worker → sağlayıcı HTTP/SMTP çağrısı tek trace'te (`traceparent` mesaj başlığında taşınır) |
| **Metrik** (`NotificationHub` meter) | `notifications.accepted`, `.published`, `.publish_failed`, `.delivered`, `.delivery_failed`, `.skipped`, `.retries_scheduled`, `.dead_lettered`, `.dlq_replayed`, `notifications.delivery.duration` (histogram); ayrıca ASP.NET Core, HttpClient ve .NET runtime metrikleri |
| **Log** | JSON konsol logu + OTLP; `NotificationId`, `CorrelationId`, `MessageId`, `Attempt` scope'ları; telefon numaraları maskelenir |
| **Health** | `/health/live` (süreç ayakta), `/health/ready` (PostgreSQL + broker erişilebilir) |

---

## Genişletme: yeni sağlayıcı / yeni kanal

**Yeni SMS sağlayıcısı** (ör. İleti Merkezi) eklemek için tek bir sınıf yeterlidir:

```csharp
public sealed class IletiMerkeziSmsProvider(IHttpClientFactory factory, IOptions<SmsOptions> options)
    : IDeliveryProvider<SmsMessage>
{
    public string Name => "IletiMerkezi";

    public async Task<string?> SendAsync(SmsMessage message, CancellationToken ct)
    {
        using var client = factory.CreateClient("iletimerkezi");
        using var response = await client.PostAsJsonAsync("api/send-sms/json", /* sağlayıcı gövdesi */ new { }, ct);
        if (!response.IsSuccessStatusCode)
            throw await HttpDeliveryErrors.FromResponseAsync(Name, response, ct); // 429/5xx → geçici, 4xx → kalıcı

        return /* sağlayıcı mesaj numarası */ null;
    }
}
```

`AddSmsChannel` içinde `services.AddSingleton<IDeliveryProvider<SmsMessage>, IletiMerkeziSmsProvider>()` ile kaydedip
`Sms:Chain:Providers` listesine `"IletiMerkezi"` yazın. Fail-over, circuit breaker, retry ve DLQ otomatik olarak devreye girer.

**Yeni kanal** (ör. Push, WhatsApp, Teams, Slack, Webhook):
1. `NotificationChannel` enum'una değer ekleyin (routing key otomatik: `notifications.push`).
2. API doğrulayıcısına alıcı formatı kuralını ekleyin.
3. `NotificationHub.Workers.Email` projesini örnek alarak yeni bir worker oluşturun: `IChannelSender` + sağlayıcılar + `AddChannelWorker(NotificationChannel.Push)`.
Kuyruk, retry ve DLQ topolojisi kanal için otomatik oluşturulur.

---

## Proje yapısı

```text
├── src
│   ├── NotificationHub.Contracts        # Broker mesaj sözleşmesi, başlık sabitleri, JSON ayarları
│   ├── NotificationHub.Core             # Domain (Notification, Template, Outbox), iş servisleri, retry politikası,
│   │                                    # teslim pipeline'ı, sağlayıcı zinciri — altyapı bağımlılığı yok
│   ├── NotificationHub.Infrastructure   # EF Core/PostgreSQL, outbox relay, RabbitMQ & Kafka, Scriban, OpenTelemetry, hosting
│   ├── NotificationHub.Api              # Minimal API uçları, API anahtarı auth, rate limiting, doğrulama, OpenAPI
│   ├── NotificationHub.Workers.Email    # SMTP (MailKit), SendGrid, Mailgun
│   └── NotificationHub.Workers.Sms      # Netgsm, Twilio, Vonage, Log (geliştirme)
├── deploy
│   ├── docker-compose.yml               # Tam yerel yığın (+ kafka profili)
│   ├── compose.env.example              # Ortam değişkeni şablonu (yalnızca yer tutucular)
│   └── k8s/                             # Kustomize + KEDA manifestleri
├── .github/workflows/ci.yml             # Build + GHCR imaj yayını
├── Dockerfile                           # Tüm servisler için çok aşamalı imaj
└── Directory.Packages.props             # Merkezi paket sürüm yönetimi
```

## Yol haritası

- [ ] Birim testleri ve Testcontainers ile (PostgreSQL, RabbitMQ, Kafka) entegrasyon testleri
- [ ] Sağlayıcı teslim raporu webhook'ları (Twilio status callback, SendGrid Event Webhook, Netgsm rapor) → `Delivered / Bounced` durumları
- [ ] Push (FCM / APNs), WhatsApp Business, Microsoft Teams ve genel Webhook kanalları
- [ ] Kullanıcı tercih merkezi (abonelikten çıkma, sessiz saatler, kanal tercihi) ve İYS sorgu entegrasyonu
- [ ] Alıcı bazında hız sınırlama ve tekilleştirme penceresi
- [ ] Ek dosya (attachment) desteği ve şablonlarda düzen (layout) kalıtımı
- [ ] Yönetim arayüzü (şablon editörü, DLQ gezgini, gönderim istatistikleri)
- [ ] Helm chart

## Lisans

[MIT](LICENSE) © 2026 bareng500

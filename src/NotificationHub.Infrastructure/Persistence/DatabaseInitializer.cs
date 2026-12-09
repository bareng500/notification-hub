using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NotificationHub.Contracts;
using NotificationHub.Core.Domain;

namespace NotificationHub.Infrastructure.Persistence;

public static class DatabaseInitializer
{
    /// <summary>
    /// Development convenience: creates the schema and seeds sample templates.
    /// For production, generate migrations instead:
    /// <c>dotnet ef migrations add Initial -p src/NotificationHub.Infrastructure -s src/NotificationHub.Api</c>.
    /// </summary>
    public static async Task InitializeNotificationDatabaseAsync(this IServiceProvider services, CancellationToken cancellationToken = default)
    {
        var options = services.GetRequiredService<IOptions<DatabaseOptions>>().Value;
        if (!options.EnsureCreated && !options.SeedSampleTemplates)
        {
            return;
        }

        await using var scope = services.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<NotificationDbContext>();
        var logger = scope.ServiceProvider.GetRequiredService<ILoggerFactory>().CreateLogger("NotificationHub.DatabaseInitializer");
        var time = scope.ServiceProvider.GetRequiredService<TimeProvider>();

        if (options.EnsureCreated)
        {
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    var created = await db.Database.EnsureCreatedAsync(cancellationToken);
                    logger.LogInformation(created ? "Database schema created" : "Database schema already exists");
                    break;
                }
                catch (Exception ex) when (attempt < 10 && !cancellationToken.IsCancellationRequested)
                {
                    logger.LogWarning(ex, "Database not reachable yet (attempt {Attempt}/10); retrying in 3s", attempt);
                    await Task.Delay(TimeSpan.FromSeconds(3), cancellationToken);
                }
            }
        }

        if (options.SeedSampleTemplates && !await db.Templates.AnyAsync(cancellationToken))
        {
            var templates = SampleTemplates.Create(time.GetUtcNow());
            db.Templates.AddRange(templates);
            await db.SaveChangesAsync(cancellationToken);
            logger.LogInformation("Seeded {Count} sample templates", templates.Count);
        }
    }
}

internal static class SampleTemplates
{
    public static IReadOnlyList<NotificationTemplate> Create(DateTimeOffset now)
    {
        var templates = new List<NotificationTemplate>
        {
            NotificationTemplate.Create(
                "welcome", NotificationChannel.Email, "tr-TR", 1,
                "Hoş geldin {{ name }}!",
                """
                Merhaba {{ name }},

                {{ product }} ailesine hoş geldin. Hesabını hemen kullanmaya başlayabilirsin:
                {{ login_url }}

                Sevgiler,
                {{ product }} Ekibi
                """,
                """
                <div style="font-family:Segoe UI,Arial,sans-serif;max-width:560px;margin:auto">
                  <h2>Merhaba {{ name }} 👋</h2>
                  <p><strong>{{ product }}</strong> ailesine hoş geldin. Hesabını hemen kullanmaya başlayabilirsin.</p>
                  <p><a href="{{ login_url }}" style="background:#2563eb;color:#fff;padding:10px 18px;border-radius:6px;text-decoration:none">Giriş yap</a></p>
                  <p style="color:#6b7280;font-size:12px">{{ product }} Ekibi</p>
                </div>
                """,
                "Yeni kullanıcı karşılama e-postası", "seed", now),

            NotificationTemplate.Create(
                "welcome", NotificationChannel.Email, "en-US", 1,
                "Welcome aboard, {{ name }}!",
                """
                Hi {{ name }},

                Welcome to {{ product }}. You can start using your account right away:
                {{ login_url }}

                Cheers,
                The {{ product }} Team
                """,
                """
                <div style="font-family:Segoe UI,Arial,sans-serif;max-width:560px;margin:auto">
                  <h2>Hi {{ name }} 👋</h2>
                  <p>Welcome to <strong>{{ product }}</strong>. You can start using your account right away.</p>
                  <p><a href="{{ login_url }}" style="background:#2563eb;color:#fff;padding:10px 18px;border-radius:6px;text-decoration:none">Sign in</a></p>
                  <p style="color:#6b7280;font-size:12px">The {{ product }} Team</p>
                </div>
                """,
                "New user welcome e-mail", "seed", now),

            NotificationTemplate.Create(
                "password-reset", NotificationChannel.Email, "tr-TR", 1,
                "Şifre sıfırlama talebin",
                """
                Merhaba {{ name }},

                Şifreni sıfırlamak için aşağıdaki bağlantıyı kullan. Bağlantı {{ expires_in_minutes }} dakika geçerlidir.
                {{ reset_url }}

                Bu talebi sen yapmadıysan bu e-postayı yok sayabilirsin.
                """,
                """
                <p>Merhaba {{ name }},</p>
                <p>Şifreni sıfırlamak için aşağıdaki butonu kullan. Bağlantı <strong>{{ expires_in_minutes }} dakika</strong> geçerlidir.</p>
                <p><a href="{{ reset_url }}">Şifremi sıfırla</a></p>
                <p style="color:#6b7280;font-size:12px">Bu talebi sen yapmadıysan bu e-postayı yok sayabilirsin.</p>
                """,
                "Şifre sıfırlama", "seed", now),

            NotificationTemplate.Create(
                "otp", NotificationChannel.Sms, "tr-TR", 1, null,
                "Doğrulama kodunuz: {{ code }}. Kod {{ expires_in_minutes }} dakika geçerlidir, kimseyle paylaşmayın.",
                null, "Tek kullanımlık doğrulama kodu (OTP)", "seed", now),

            NotificationTemplate.Create(
                "otp", NotificationChannel.Sms, "en-US", 1, null,
                "Your verification code is {{ code }}. It expires in {{ expires_in_minutes }} minutes. Never share it.",
                null, "One-time password (OTP)", "seed", now),

            NotificationTemplate.Create(
                "order-shipped", NotificationChannel.Sms, "tr-TR", 1, null,
                "Merhaba {{ name }}, {{ order_no }} numaralı siparişiniz kargoya verildi. Takip: {{ tracking_url }}",
                null, "Sipariş kargolandı bildirimi", "seed", now)
        };

        foreach (var template in templates)
        {
            template.Activate();
        }

        return templates;
    }
}

using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using NotificationHub.Core.Domain;

namespace NotificationHub.Infrastructure.Persistence.Configurations;

// NOTE: raw SQL fragments (filters) use the final snake_case column names.

internal sealed class NotificationConfiguration : IEntityTypeConfiguration<Notification>
{
    public void Configure(EntityTypeBuilder<Notification> builder)
    {
        builder.ToTable("notifications");
        builder.HasKey(n => n.Id);
        builder.Property(n => n.Id).ValueGeneratedNever();

        builder.Property(n => n.ClientId).HasMaxLength(100).IsRequired();
        builder.Property(n => n.Channel).HasConversion<string>().HasMaxLength(20);
        builder.Property(n => n.RecipientAddress).HasMaxLength(320).IsRequired();
        builder.Property(n => n.RecipientName).HasMaxLength(200);
        builder.Property(n => n.TemplateKey).HasMaxLength(100);
        builder.Property(n => n.Locale).HasMaxLength(20);
        builder.Property(n => n.Subject).HasMaxLength(500);
        builder.Property(n => n.Data).HasColumnType("jsonb");
        builder.Property(n => n.Metadata).HasColumnType("jsonb");
        builder.Property(n => n.Sender).HasMaxLength(320);
        builder.Property(n => n.IdempotencyKey).HasMaxLength(200);
        builder.Property(n => n.CorrelationId).HasMaxLength(200);
        builder.Property(n => n.Status).HasConversion<string>().HasMaxLength(20);
        builder.Property(n => n.LastError).HasMaxLength(2000);
        builder.Property(n => n.Provider).HasMaxLength(50);
        builder.Property(n => n.ProviderMessageId).HasMaxLength(200);

        builder.HasMany(n => n.Attempts)
            .WithOne()
            .HasForeignKey(a => a.NotificationId)
            .OnDelete(DeleteBehavior.Cascade);
        builder.Navigation(n => n.Attempts)
            .HasField("_attempts")
            .UsePropertyAccessMode(PropertyAccessMode.Field);

        builder.HasIndex(n => new { n.ClientId, n.IdempotencyKey })
            .IsUnique()
            .HasFilter("idempotency_key IS NOT NULL")
            .HasDatabaseName("ux_notifications_client_idempotency_key");
        builder.HasIndex(n => new { n.Status, n.CreatedAt });
        builder.HasIndex(n => new { n.ClientId, n.CreatedAt });
        builder.HasIndex(n => n.RecipientAddress);
        builder.HasIndex(n => n.CorrelationId);
    }
}

internal sealed class DeliveryAttemptConfiguration : IEntityTypeConfiguration<DeliveryAttempt>
{
    public void Configure(EntityTypeBuilder<DeliveryAttempt> builder)
    {
        builder.ToTable("delivery_attempts");
        builder.HasKey(a => a.Id);
        builder.Property(a => a.Id).ValueGeneratedNever();
        builder.Property(a => a.Provider).HasMaxLength(50);
        builder.Property(a => a.ErrorCode).HasMaxLength(100);
        builder.Property(a => a.Error).HasMaxLength(2000);
        builder.HasIndex(a => new { a.NotificationId, a.AttemptNumber });
    }
}

internal sealed class NotificationTemplateConfiguration : IEntityTypeConfiguration<NotificationTemplate>
{
    public void Configure(EntityTypeBuilder<NotificationTemplate> builder)
    {
        builder.ToTable("templates");
        builder.HasKey(t => t.Id);
        builder.Property(t => t.Id).ValueGeneratedNever();
        builder.Property(t => t.Key).HasMaxLength(100).IsRequired();
        builder.Property(t => t.Channel).HasConversion<string>().HasMaxLength(20);
        builder.Property(t => t.Locale).HasMaxLength(20).IsRequired();
        builder.Property(t => t.Subject).HasMaxLength(500);
        builder.Property(t => t.TextBody).IsRequired();
        builder.Property(t => t.Description).HasMaxLength(500);
        builder.Property(t => t.CreatedBy).HasMaxLength(100);

        builder.HasIndex(t => new { t.Key, t.Channel, t.Locale, t.Version })
            .IsUnique()
            .HasDatabaseName("ux_templates_key_channel_locale_version");

        // At most ONE active version per (key, channel, locale) — enforced by the database.
        builder.HasIndex(t => new { t.Key, t.Channel, t.Locale })
            .IsUnique()
            .HasFilter("is_active")
            .HasDatabaseName("ux_templates_single_active_version");
    }
}

internal sealed class OutboxMessageConfiguration : IEntityTypeConfiguration<OutboxMessage>
{
    public void Configure(EntityTypeBuilder<OutboxMessage> builder)
    {
        builder.ToTable("outbox_messages");
        builder.HasKey(o => o.Id);
        builder.Property(o => o.Id).ValueGeneratedNever();
        builder.Property(o => o.Channel).HasConversion<string>().HasMaxLength(20);
        builder.Property(o => o.MessageType).HasMaxLength(100).IsRequired();
        builder.Property(o => o.Payload).HasColumnType("jsonb").IsRequired();
        builder.Property(o => o.Headers).HasColumnType("jsonb").IsRequired();
        builder.Property(o => o.LastError).HasMaxLength(2000);

        // Partial index: the relay only ever scans pending rows.
        builder.HasIndex(o => o.AvailableAt)
            .HasFilter("processed_at IS NULL")
            .HasDatabaseName("ix_outbox_messages_pending");
        builder.HasIndex(o => o.ProcessedAt);
        builder.HasIndex(o => o.NotificationId);
    }
}

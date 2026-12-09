using System.Net.Sockets;
using MailKit;
using MailKit.Net.Smtp;
using MailKit.Security;
using Microsoft.Extensions.Options;
using MimeKit;
using MimeKit.Utils;
using NotificationHub.Core.Delivery;

namespace NotificationHub.Workers.Email.Providers;

public sealed class SmtpProviderOptions
{
    /// <summary>Any SMTP relay: Microsoft 365, Gmail/Workspace, Amazon SES SMTP, Azure Communication Services SMTP, Postfix, Mailpit (dev)...</summary>
    public string Host { get; set; } = "localhost";
    public int Port { get; set; } = 587;

    /// <summary>None | Auto | SslOnConnect | StartTls | StartTlsWhenAvailable.</summary>
    public string Security { get; set; } = "Auto";

    public string? UserName { get; set; }

    /// <summary>Supply via environment variable (Email__Smtp__Password) or a secret store.</summary>
    public string? Password { get; set; }

    public TimeSpan Timeout { get; set; } = TimeSpan.FromSeconds(30);
}

/// <summary>SMTP delivery via MailKit with precise transient/permanent classification of SMTP replies.</summary>
public sealed class SmtpEmailProvider(IOptions<EmailOptions> options) : IDeliveryProvider<EmailMessage>
{
    public string Name => "Smtp";

    public async Task<string?> SendAsync(EmailMessage message, CancellationToken cancellationToken)
    {
        var settings = options.Value.Smtp;
        var mime = BuildMessage(message);

        using var client = new SmtpClient { Timeout = (int)settings.Timeout.TotalMilliseconds };
        try
        {
            await client.ConnectAsync(settings.Host, settings.Port, ParseSecurity(settings.Security), cancellationToken);
            if (!string.IsNullOrEmpty(settings.UserName))
            {
                await client.AuthenticateAsync(settings.UserName, settings.Password ?? string.Empty, cancellationToken);
            }

            await client.SendAsync(mime, cancellationToken);
            await client.DisconnectAsync(quit: true, cancellationToken);
            return mime.MessageId;
        }
        catch (SmtpCommandException ex)
        {
            throw Classify(ex);
        }
        catch (SmtpProtocolException ex)
        {
            throw DeliveryException.Transient(Name, $"SMTP protocol error: {ex.Message}", "smtp_protocol_error", ex);
        }
        catch (AuthenticationException ex)
        {
            // Our credentials, not the recipient: fail over / retry later.
            throw DeliveryException.Transient(Name, $"SMTP authentication failed: {ex.Message}", "smtp_auth_failed", ex);
        }
        catch (Exception ex) when (ex is IOException or SocketException or SslHandshakeException or ServiceNotConnectedException)
        {
            throw DeliveryException.Transient(Name, $"SMTP connection error: {ex.Message}", "smtp_connection_error", ex);
        }
    }

    private DeliveryException Classify(SmtpCommandException ex)
    {
        var code = (int)ex.StatusCode;

        // 5xx for the recipient or the content is final (unknown mailbox, rejected as spam, ...).
        // 5xx for our sender and every 4xx are provider-side/temporary → fail over and retry.
        var permanent = code >= 500 &&
                        ex.ErrorCode is SmtpErrorCode.RecipientNotAccepted or SmtpErrorCode.MessageNotAccepted;

        return new DeliveryException(
            $"SMTP {code} ({ex.ErrorCode}): {ex.Message}",
            isTransient: !permanent,
            errorCode: $"smtp_{code}",
            provider: Name,
            inner: ex);
    }

    private static MimeMessage BuildMessage(EmailMessage message)
    {
        var mime = new MimeMessage();
        mime.From.Add(new MailboxAddress(message.FromName ?? string.Empty, message.FromAddress));
        mime.To.Add(new MailboxAddress(message.ToName ?? string.Empty, message.ToAddress));
        if (!string.IsNullOrWhiteSpace(message.ReplyTo))
        {
            mime.ReplyTo.Add(MailboxAddress.Parse(message.ReplyTo));
        }

        var domain = message.FromAddress[(message.FromAddress.IndexOf('@') + 1)..];
        mime.MessageId = MimeUtils.GenerateMessageId(domain);
        mime.Subject = message.Subject;
        mime.Headers.Add("X-Notification-Id", message.NotificationId.ToString());
        if (!string.IsNullOrEmpty(message.CorrelationId))
        {
            mime.Headers.Add("X-Correlation-Id", message.CorrelationId);
        }

        mime.Body = new BodyBuilder
        {
            TextBody = message.TextBody,
            HtmlBody = message.HtmlBody
        }.ToMessageBody();

        return mime;
    }

    private static SecureSocketOptions ParseSecurity(string value) =>
        Enum.TryParse<SecureSocketOptions>(value, ignoreCase: true, out var parsed) ? parsed : SecureSocketOptions.Auto;
}

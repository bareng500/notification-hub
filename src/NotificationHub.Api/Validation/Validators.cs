using System.Net.Mail;
using System.Text.Json;
using System.Text.RegularExpressions;
using FluentValidation;
using Microsoft.Extensions.Options;
using NotificationHub.Api.Models;
using NotificationHub.Contracts;
using NotificationHub.Core.Notifications;
using NotificationHub.Core.Templates;

namespace NotificationHub.Api.Validation;

public static partial class RecipientRules
{
    public const int MaxSmsLength = 1600;

    public static bool IsValidEmail(string? address) =>
        !string.IsNullOrWhiteSpace(address) &&
        address.Length <= 320 &&
        MailAddress.TryCreate(address, out var parsed) &&
        string.Equals(parsed.Address, address.Trim(), StringComparison.OrdinalIgnoreCase);

    /// <summary>E.164: "+" followed by 8–15 digits, no leading zero in the country code.</summary>
    public static bool IsValidE164(string? phone) => phone is not null && E164().IsMatch(phone.Trim());

    [GeneratedRegex(@"^\+[1-9]\d{7,14}$", RegexOptions.CultureInvariant)]
    private static partial Regex E164();
}

public sealed class SendNotificationRequestValidator : AbstractValidator<SendNotificationRequest>
{
    public SendNotificationRequestValidator(IOptions<NotificationOptions> options, TimeProvider time)
    {
        RuleFor(x => x.Channel).IsInEnum();

        RuleFor(x => x.Recipient).NotNull();
        When(x => x.Recipient is not null, () =>
        {
            RuleFor(x => x.Recipient.Address)
                .Must(RecipientRules.IsValidEmail)
                .When(x => x.Channel == NotificationChannel.Email)
                .WithMessage("recipient.address must be a valid e-mail address.");

            RuleFor(x => x.Recipient.Address)
                .Must(RecipientRules.IsValidE164)
                .When(x => x.Channel == NotificationChannel.Sms)
                .WithMessage("recipient.address must be an E.164 phone number: '+' + country code + subscriber number.");

            RuleFor(x => x.Recipient.Name).MaximumLength(200);
        });

        RuleFor(x => x)
            .Must(x => string.IsNullOrWhiteSpace(x.TemplateKey) ^ (x.Content is null))
            .WithName("templateKey")
            .WithMessage("Provide either 'templateKey' or 'content' (exactly one of them).");

        RuleFor(x => x.TemplateKey!)
            .Must(TemplateKeys.IsValid)
            .When(x => !string.IsNullOrWhiteSpace(x.TemplateKey))
            .WithMessage("templateKey must match ^[a-z0-9][a-z0-9._-]{0,99}$.");

        RuleFor(x => x.Locale!)
            .Must(LocaleNames.IsValid)
            .When(x => !string.IsNullOrWhiteSpace(x.Locale))
            .WithMessage("locale must be a BCP-47 tag such as 'tr-TR' or 'en'.");

        RuleFor(x => x.Data)
            .Must(d => d is null || d.Value.ValueKind is JsonValueKind.Object or JsonValueKind.Null)
            .WithMessage("data must be a JSON object.");

        When(x => x.Content is not null, () =>
        {
            RuleFor(x => x.Content!.Body).NotEmpty();
            RuleFor(x => x.Content!.Subject)
                .NotEmpty()
                .MaximumLength(500)
                .When(x => x.Channel == NotificationChannel.Email);
            RuleFor(x => x.Content!.Body)
                .MaximumLength(RecipientRules.MaxSmsLength)
                .When(x => x.Channel == NotificationChannel.Sms);
            RuleFor(x => x.Content!.HtmlBody)
                .Empty()
                .When(x => x.Channel == NotificationChannel.Sms)
                .WithMessage("SMS notifications cannot have an HTML body.");
        });

        RuleFor(x => x.ScheduledAt)
            .Must(at => at is null || at.Value <= time.GetUtcNow() + options.Value.MaxScheduleAhead)
            .WithMessage($"scheduledAt cannot be more than {options.Value.MaxScheduleAhead.TotalDays:0} days ahead.");

        RuleFor(x => x.Metadata)
            .Must(m => m is null || m.Count <= 20)
            .WithMessage("metadata supports at most 20 entries.");
        RuleForEach(x => x.Metadata)
            .Must(kv => kv.Key.Length <= 64 && (kv.Value?.Length ?? 0) <= 512)
            .WithMessage("metadata keys are limited to 64 and values to 512 characters.");

        RuleFor(x => x.Sender).MaximumLength(320);
        RuleFor(x => x.CorrelationId).MaximumLength(200);
        RuleFor(x => x.IdempotencyKey).MaximumLength(200);
    }
}

public sealed class BatchSendRequestValidator : AbstractValidator<BatchSendRequest>
{
    public BatchSendRequestValidator(IOptions<NotificationOptions> options, IValidator<SendNotificationRequest> itemValidator)
    {
        RuleFor(x => x.Items)
            .NotEmpty()
            .Must(items => items.Count <= options.Value.MaxBatchSize)
            .WithMessage($"A batch may contain at most {options.Value.MaxBatchSize} items.");

        RuleForEach(x => x.Items).SetValidator(itemValidator);
    }
}

public sealed class CreateTemplateRequestValidator : AbstractValidator<CreateTemplateRequest>
{
    public CreateTemplateRequestValidator()
    {
        RuleFor(x => x.Key).NotEmpty().Must(TemplateKeys.IsValid)
            .WithMessage("key must match ^[a-z0-9][a-z0-9._-]{0,99}$.");
        RuleFor(x => x.Channel).IsInEnum();
        RuleFor(x => x.Locale).NotEmpty().Must(LocaleNames.IsValid)
            .WithMessage("locale must be a BCP-47 tag such as 'tr-TR' or 'en'.");
        RuleFor(x => x.TextBody).NotEmpty().MaximumLength(100_000);
        RuleFor(x => x.HtmlBody).MaximumLength(500_000);
        RuleFor(x => x.Subject).MaximumLength(500);
        RuleFor(x => x.Subject).NotEmpty().When(x => x.Channel == NotificationChannel.Email);
        RuleFor(x => x.Description).MaximumLength(500);
    }
}

public sealed class TemplatePreviewRequestValidator : AbstractValidator<TemplatePreviewRequest>
{
    public TemplatePreviewRequestValidator()
    {
        RuleFor(x => x)
            .Must(x => x.TemplateId is not null || !string.IsNullOrWhiteSpace(x.Key))
            .WithName("templateId")
            .WithMessage("Provide 'templateId' or 'key'.");
        RuleFor(x => x.Data)
            .Must(d => d is null || d.Value.ValueKind is JsonValueKind.Object or JsonValueKind.Null)
            .WithMessage("data must be a JSON object.");
    }
}

/// <summary>Runs the FluentValidation validator of <typeparamref name="T"/> and returns 400 + validation problem details.</summary>
public sealed class ValidationFilter<T> : IEndpointFilter where T : class
{
    public async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        var validator = context.HttpContext.RequestServices.GetService<IValidator<T>>();
        var argument = context.Arguments.OfType<T>().FirstOrDefault();

        if (validator is not null && argument is not null)
        {
            var result = await validator.ValidateAsync(argument, context.HttpContext.RequestAborted);
            if (!result.IsValid)
            {
                return TypedResults.ValidationProblem(result.ToDictionary());
            }
        }

        return await next(context);
    }
}

public static class ValidationExtensions
{
    public static RouteHandlerBuilder WithValidation<T>(this RouteHandlerBuilder builder) where T : class =>
        builder.AddEndpointFilter<ValidationFilter<T>>().ProducesValidationProblem();
}

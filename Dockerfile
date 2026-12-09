# syntax=docker/dockerfile:1.7
# One Dockerfile for every deployable:
#   docker build --build-arg PROJECT=NotificationHub.Api           -t notification-hub/api .
#   docker build --build-arg PROJECT=NotificationHub.Workers.Email -t notification-hub/email-worker .
#   docker build --build-arg PROJECT=NotificationHub.Workers.Sms   -t notification-hub/sms-worker .

ARG PROJECT=NotificationHub.Api

FROM mcr.microsoft.com/dotnet/sdk:11.0 AS build
ARG PROJECT
WORKDIR /src

# Restore layer (cached until a project file or the central package versions change)
COPY global.json nuget.config Directory.Build.props Directory.Packages.props ./
COPY src/NotificationHub.Contracts/NotificationHub.Contracts.csproj src/NotificationHub.Contracts/
COPY src/NotificationHub.Core/NotificationHub.Core.csproj src/NotificationHub.Core/
COPY src/NotificationHub.Infrastructure/NotificationHub.Infrastructure.csproj src/NotificationHub.Infrastructure/
COPY src/NotificationHub.Api/NotificationHub.Api.csproj src/NotificationHub.Api/
COPY src/NotificationHub.Workers.Email/NotificationHub.Workers.Email.csproj src/NotificationHub.Workers.Email/
COPY src/NotificationHub.Workers.Sms/NotificationHub.Workers.Sms.csproj src/NotificationHub.Workers.Sms/
RUN dotnet restore src/${PROJECT}/${PROJECT}.csproj

COPY src/ src/
RUN dotnet publish src/${PROJECT}/${PROJECT}.csproj -c Release -o /app/publish --no-restore -p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
ARG PROJECT
ENV APP_DLL=${PROJECT}.dll \
    ASPNETCORE_HTTP_PORTS=8080 \
    DOTNET_gcServer=1 \
    DOTNET_EnableDiagnostics=0
WORKDIR /app
COPY --from=build /app/publish .
EXPOSE 8080
USER $APP_UID
ENTRYPOINT ["sh", "-c", "exec dotnet \"$APP_DLL\""]

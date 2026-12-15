FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS base
WORKDIR /app
EXPOSE 8080
EXPOSE 8081

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG BUILD_CONFIGURATION=Release
WORKDIR /src

# Copy Central Package Management props and project files for dependency resolution
COPY ["Directory.Packages.props", "./"]
COPY ["Lamina/Lamina.csproj", "Lamina/"]
COPY ["Lamina.WebApi/Lamina.WebApi.csproj", "Lamina.WebApi/"]
COPY ["Lamina.Core/Lamina.Core.csproj", "Lamina.Core/"]
COPY ["Lamina.Storage.Core/Lamina.Storage.Core.csproj", "Lamina.Storage.Core/"]
COPY ["Lamina.Storage.Filesystem/Lamina.Storage.Filesystem.csproj", "Lamina.Storage.Filesystem/"]
COPY ["Lamina.Storage.InMemory/Lamina.Storage.InMemory.csproj", "Lamina.Storage.InMemory/"]
COPY ["Lamina.Storage.Sql/Lamina.Storage.Sql.csproj", "Lamina.Storage.Sql/"]
COPY ["Lamina.Coordination.Cluster/Lamina.Coordination.Cluster.csproj", "Lamina.Coordination.Cluster/"]

# Restore dependencies
RUN dotnet restore "Lamina/Lamina.csproj"

# Copy all source code
COPY . .

# Build the application
WORKDIR "/src/Lamina"
RUN dotnet build "./Lamina.csproj" -c $BUILD_CONFIGURATION -o /app/build

FROM build AS publish
ARG BUILD_CONFIGURATION=Release
ARG SOURCE_REVISION=unknown
ARG APP_VERSION
RUN if [ -n "$APP_VERSION" ]; then \
      dotnet publish "./Lamina.csproj" -c "$BUILD_CONFIGURATION" -o /app/publish /p:UseAppHost=false /p:SourceRevisionId="$SOURCE_REVISION" "/p:Version=$APP_VERSION"; \
    else \
      dotnet publish "./Lamina.csproj" -c "$BUILD_CONFIGURATION" -o /app/publish /p:UseAppHost=false /p:SourceRevisionId="$SOURCE_REVISION"; \
    fi

FROM base AS final
ARG SOURCE_REVISION=unknown
LABEL org.opencontainers.image.revision="$SOURCE_REVISION"
WORKDIR /app
COPY --from=publish /app/publish .

# Make the container compatible with OpenShift's arbitrary UID requirement
# while remaining backwards compatible with standard Docker/Kubernetes
RUN chgrp -R 0 /app && \
    chmod -R g=u /app && \
    chmod g+w /app

# Create directories that the app might need to write to
RUN mkdir -p /data /metadata && \
    chgrp -R 0 /data /metadata && \
    chmod -R g=u /data /metadata

# .NET needs a writable home directory for some operations
ENV HOME=/app
ENV DOTNET_CLI_HOME=/app

# Run as non-root user (compatible with both OpenShift and standard deployments)
# OpenShift will override this with an arbitrary UID from the project range
USER 1001

ENTRYPOINT ["dotnet", "Lamina.dll"]

FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /source
COPY src/RelayGrid.Api/RelayGrid.Api.csproj src/RelayGrid.Api/
RUN dotnet restore src/RelayGrid.Api/RelayGrid.Api.csproj
COPY src/ src/
COPY docs/ docs/
RUN dotnet publish src/RelayGrid.Api/RelayGrid.Api.csproj -c Release --no-restore -o /app
FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app .
ENV ASPNETCORE_URLS=http://+:8080 RELAYGRID_DB=/data/relaygrid.db
RUN mkdir /data && chown app:app /data
USER app
EXPOSE 8080
ENTRYPOINT ["dotnet","RelayGrid.Api.dll"]

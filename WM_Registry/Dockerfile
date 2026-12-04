FROM eclipse-temurin:17-jdk AS build
WORKDIR /build
COPY src ./src
RUN mkdir -p /classes && find src -name '*.java' -print | xargs javac --release 17 -encoding UTF-8 -d /classes
FROM eclipse-temurin:17-jdk
WORKDIR /app
COPY --from=build /classes /app/classes
COPY entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh
EXPOSE 8443
ENTRYPOINT ["/app/entrypoint.sh"]

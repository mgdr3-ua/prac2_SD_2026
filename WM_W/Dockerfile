FROM eclipse-temurin:17-jdk AS build
WORKDIR /build
COPY src ./src
RUN mkdir -p /classes && find src -name '*.java' -print | xargs javac --release 17 -encoding UTF-8 -d /classes
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /classes /app/classes
EXPOSE 8082
ENTRYPOINT ["java","-cp","/app/classes","es.ua.sd.weather.WeatherOffice"]

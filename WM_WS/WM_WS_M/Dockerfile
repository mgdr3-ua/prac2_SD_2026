FROM eclipse-temurin:17-jdk AS build
WORKDIR /build
COPY *.java ./
RUN javac --release 17 -encoding UTF-8 *.java
FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /build/*.class ./
EXPOSE 5001
ENTRYPOINT ["java", "-cp", "/app", "WM_WS_M"]
CMD ["5001", "central", "6000", "WS-01", "River Park"]

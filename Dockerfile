# Build the server jar.
FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY mvnw pom.xml ./
COPY .mvn .mvn
RUN ./mvnw -B -q dependency:go-offline
COPY src src
RUN ./mvnw -B -q -DskipTests package

# Run it on a JRE, as an unprivileged user, with the database on a volume.
FROM eclipse-temurin:21-jre
RUN useradd --system --uid 10001 streamforge && mkdir /data && chown streamforge /data
COPY --from=build /src/target/streamforge.jar /app/streamforge.jar
USER streamforge
ENV STREAMFORGE_DB=/data/streamforge.db PORT=8080 JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/streamforge.jar"]
CMD ["serve"]

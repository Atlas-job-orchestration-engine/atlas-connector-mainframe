FROM maven:3.9.9-eclipse-temurin-21-alpine AS builder
WORKDIR /build

COPY pom.xml .
COPY src ./src
COPY contracts ./contracts
COPY examples ./examples

RUN mvn -B -DskipTests clean package

FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

RUN addgroup -S atlas && adduser -S atlas -G atlas
COPY --from=builder /build/target/tk5-jcl-cli-0.0.1-SNAPSHOT.jar /app/mainframe-connector.jar

RUN chown -R atlas:atlas /app
USER atlas

EXPOSE 9080
HEALTHCHECK --interval=15s --timeout=5s --start-period=25s --retries=3 \
  CMD wget -qO- http://localhost:9080/actuator/health || exit 1

ENTRYPOINT ["java", "-jar", "/app/mainframe-connector.jar"]

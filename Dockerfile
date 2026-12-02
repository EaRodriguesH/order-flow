# syntax=docker/dockerfile:1.7
FROM eclipse-temurin:17-jdk-alpine AS build
ARG SERVICE_MODULE
WORKDIR /workspace

COPY mvnw pom.xml ./
COPY .mvn .mvn
COPY common-events/pom.xml common-events/pom.xml
COPY orders-api/pom.xml orders-api/pom.xml
COPY payment-service/pom.xml payment-service/pom.xml
COPY inventory-service/pom.xml inventory-service/pom.xml
COPY notification-service/pom.xml notification-service/pom.xml
COPY common-events/src common-events/src
COPY ${SERVICE_MODULE}/src ${SERVICE_MODULE}/src

RUN --mount=type=cache,target=/root/.m2,sharing=locked \
    chmod +x mvnw \
    && ./mvnw -B -pl ${SERVICE_MODULE} -am package -DskipTests \
    && cp ${SERVICE_MODULE}/target/*.jar /workspace/app.jar

FROM eclipse-temurin:17-jre-alpine
WORKDIR /app

RUN apk add --no-cache curl \
    && addgroup -S appgroup \
    && adduser -S appuser -G appgroup

COPY --from=build /workspace/app.jar /app/app.jar
RUN chown appuser:appgroup /app/app.jar

USER appuser

ENTRYPOINT ["java", "-jar", "/app/app.jar"]

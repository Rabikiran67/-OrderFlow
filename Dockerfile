# syntax=docker/dockerfile:1
# One image definition for every Spring Boot app of the repo: docker build --build-arg MODULE=order-service .

########## build ##########
FROM eclipse-temurin:21-jdk AS build
WORKDIR /workspace

# 1. Build files only, so the dependency layer is reused until a pom.xml changes.
COPY mvnw ./
COPY .mvn .mvn
COPY pom.xml ./
COPY common-events/pom.xml common-events/
COPY messaging-support/pom.xml messaging-support/
COPY discovery-server/pom.xml discovery-server/
COPY api-gateway/pom.xml api-gateway/
COPY order-service/pom.xml order-service/
COPY inventory-service/pom.xml inventory-service/
COPY payment-service/pom.xml payment-service/
COPY notification-service/pom.xml notification-service/
COPY coverage-report/pom.xml coverage-report/
RUN chmod +x mvnw \
 && ./mvnw -q -B dependency:go-offline -DexcludeGroupIds=com.orderflow

# 2. Sources, then build only the requested module and the modules it depends on.
ARG MODULE
COPY common-events/src common-events/src
COPY messaging-support/src messaging-support/src
COPY ${MODULE}/src ${MODULE}/src
RUN ./mvnw -q -B -pl ${MODULE} -am package -DskipTests \
 && java -Djarmode=tools -jar ${MODULE}/target/${MODULE}-*.jar extract --layers --launcher --destination /extracted

########## runtime ##########
FROM eclipse-temurin:21-jre-alpine
ARG PORT=8080
ENV SERVER_PORT=${PORT}
WORKDIR /app
RUN addgroup -S app && adduser -S app -G app
USER app

# Least to most frequently changing layers, so a code change only rebuilds the last one.
COPY --from=build --chown=app:app /extracted/dependencies/ ./
COPY --from=build --chown=app:app /extracted/spring-boot-loader/ ./
COPY --from=build --chown=app:app /extracted/snapshot-dependencies/ ./
COPY --from=build --chown=app:app /extracted/application/ ./

EXPOSE ${PORT}
HEALTHCHECK --interval=10s --timeout=5s --start-period=90s --retries=6 \
  CMD wget -qO- "http://localhost:${SERVER_PORT}/actuator/health" > /dev/null || exit 1
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-XX:+ExitOnOutOfMemoryError", "org.springframework.boot.loader.launch.JarLauncher"]

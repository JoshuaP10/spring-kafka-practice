# Build the jar first on the host:  mvn -q clean package -DskipTests
# Then build this image (see k8s/README in the main README).
#
# Single-stage: copy the pre-built Spring Boot jar onto a slim JRE 24.
FROM eclipse-temurin:24-jre

WORKDIR /app
# The Spring Boot fat jar produced by `mvn package`.
COPY target/spring-kafka-listener-0.1.0.jar app.jar

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]

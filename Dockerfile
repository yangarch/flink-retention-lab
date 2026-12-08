FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -B dependency:go-offline
COPY src src
RUN mvn -B verify

FROM flink:1.20.4-scala_2.12-java17
USER root
RUN mkdir -p /checkpoints && chown flink:flink /checkpoints
COPY --from=build /build/target/retention-lab.jar /opt/flink/usrlib/retention-lab.jar
USER flink

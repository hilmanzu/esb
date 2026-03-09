FROM openjdk:17-jdk-slim

WORKDIR /app

COPY target/camel-esb.jar app.jar

ENTRYPOINT ["java","-jar","app.jar"]
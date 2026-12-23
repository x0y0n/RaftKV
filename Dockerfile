# Builds the jar and a small Java runtime that contains only what RaftKV needs.
FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /src
COPY gradlew settings.gradle build.gradle ./
COPY gradle gradle
COPY src/main src/main
RUN ./gradlew --no-daemon jar \
    && jlink --add-modules java.base --strip-java-debug-attributes --no-header-files --no-man-pages --compress zip-6 \
        --output /jre

FROM alpine:3.22
COPY --from=build /jre /jre
COPY --from=build /src/build/libs/raftkv.jar /raftkv.jar
# A new volume gets the owner of this directory, so the user without root rights can write to it.
RUN adduser -D raftkv && mkdir /data && chown raftkv /data
USER raftkv
ENTRYPOINT ["/jre/bin/java", "-Xmx256m", "-jar", "/raftkv.jar"]

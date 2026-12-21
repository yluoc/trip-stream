FROM eclipse-temurin:17.0.21.1_2-jre-noble AS layers
WORKDIR /build
# The jar comes from `make api-jar`, through the compose build's `jar` context.
COPY --from=jar api.jar .
RUN java -Djarmode=tools -jar api.jar extract --layers --launcher --destination extracted

FROM eclipse-temurin:17.0.21.1_2-jre-noble
RUN useradd --system --uid 10001 --no-create-home api
WORKDIR /app
# Least to most often changed, so a code change rebuilds only the last layer.
COPY --from=layers /build/extracted/dependencies/ ./
COPY --from=layers /build/extracted/spring-boot-loader/ ./
COPY --from=layers /build/extracted/snapshot-dependencies/ ./
COPY --from=layers /build/extracted/application/ ./
USER 10001
EXPOSE 8080
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]

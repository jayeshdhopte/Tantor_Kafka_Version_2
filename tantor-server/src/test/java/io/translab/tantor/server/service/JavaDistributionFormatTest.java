package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.translab.tantor.server.config.ArtifactRepositoryProperties;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JavaDistributionFormatTest {

    @Test
    void catalogResolvesRpmTarGzAndLegacyMetadataSafely() throws Exception {
        String rpmId = UUID.randomUUID().toString();
        String legacyId = UUID.randomUUID().toString();
        String mismatchId = UUID.randomUUID().toString();
        String sha = "e".repeat(64);

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        try {
            server.createContext("/api/v1/artifacts/" + rpmId, exchange -> respondJson(exchange, """
                    {
                      "id": "%s",
                      "serviceType": "JAVA",
                      "version": "21.0.13",
                      "fileName": "temurin-21-jdk-21.0.13.rpm",
                      "packageFormat": "RPM",
                      "sha256": "%s",
                      "status": "AVAILABLE"
                    }
                    """.formatted(rpmId, sha)));
            server.createContext("/api/v1/artifacts/" + legacyId, exchange -> respondJson(exchange, """
                    {
                      "id": "%s",
                      "serviceType": "JAVA",
                      "version": "17.0.21",
                      "fileName": "OpenJDK17.tar.gz",
                      "sha256": "%s",
                      "status": "AVAILABLE"
                    }
                    """.formatted(legacyId, sha)));
            server.createContext("/api/v1/artifacts/" + mismatchId, exchange -> respondJson(exchange, """
                    {
                      "id": "%s",
                      "serviceType": "JAVA",
                      "version": "21.0.13",
                      "fileName": "temurin-21-jdk.tar.gz",
                      "packageFormat": "RPM",
                      "sha256": "%s",
                      "status": "AVAILABLE"
                    }
                    """.formatted(mismatchId, sha)));
            server.start();

            ArtifactRepositoryProperties props = new ArtifactRepositoryProperties();
            props.setInternalUrl(URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
            AddNodeArtifactCatalog catalog = new AddNodeArtifactCatalog(props, new ObjectMapper());

            var rpmArtifact = catalog.resolveType("JAVA", "21.0.13", rpmId);
            assertThat(rpmArtifact.fileName()).isEqualTo("temurin-21-jdk-21.0.13.rpm");
            assertThat(rpmArtifact.packageFormat()).isEqualTo("RPM");

            var legacyArtifact = catalog.resolveType("JAVA", "17.0.21", legacyId);
            assertThat(legacyArtifact.fileName()).isEqualTo("OpenJDK17.tar.gz");
            assertThat(legacyArtifact.packageFormat()).isEqualTo("TAR_GZ");

            assertThatThrownBy(() -> catalog.resolveType("JAVA", "21.0.13", mismatchId))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not match filename");
        } finally {
            server.stop(0);
        }
    }

    private static void respondJson(com.sun.net.httpserver.HttpExchange exchange, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
        exchange.close();
    }
}

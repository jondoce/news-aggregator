package com.newsaggregator.client;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.time.Instant;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;

class DevToClientTest {

    private MockWebServer mockWebServer;
    private DevToClient client;

    @BeforeEach
    void setUp() throws IOException {
        mockWebServer = new MockWebServer();
        mockWebServer.start();
        client = new DevToClient(WebClient.builder(), mockWebServer.url("/").toString());
    }

    @AfterEach
    void tearDown() throws IOException {
        mockWebServer.shutdown();
    }

    @Test
    void fetch_shouldMapJsonFieldsToNewsItem() throws IOException {
        String json = new String(Objects.requireNonNull(getClass().getResourceAsStream("/devto.json")).readAllBytes());

        mockWebServer.enqueue(new MockResponse()
                .setBody(json)
                .addHeader("Content-Type", "application/json"));

        StepVerifier.create(client.fetch(10).next())
                .assertNext(item -> {
                    assertThat(item.source()).isEqualTo("Dev.to");
                    assertThat(item.title()).isEqualTo("Meme Monday");
                    assertThat(item.url()).isEqualTo("https://dev.to/ben/meme-monday-98e");
                    assertThat(item.publishedAt()).isEqualTo(Instant.parse("2026-04-27T13:11:07Z"));
                    assertThat(item.score()).isEqualTo(24);
                })
                .verifyComplete();
    }

    @Test
    void fetch_shouldPropagateErrorOnServerFailure() {
        mockWebServer.enqueue(new MockResponse().setResponseCode(500));

        // The client has no onErrorResume — error propagates.
        // Resilience is handled at the NewsAggregatorService level.
        StepVerifier.create(client.fetch(10))
                .verifyError(WebClientResponseException.InternalServerError.class);
    }

    @Test
    void fetch_shouldReturnNewsItemsWithCorrectSource() throws IOException {
        String json = new String(Objects.requireNonNull(getClass().getResourceAsStream("/devto.json")).readAllBytes());

        mockWebServer.enqueue(new MockResponse()
                .setBody(json)
                .addHeader("Content-Type", "application/json"));

        StepVerifier.create(client.fetch(10))
                .recordWith(java.util.ArrayList::new)
                .thenConsumeWhile(item -> true)
                .consumeRecordedWith(items -> {
                    assertThat(items).isNotEmpty();
                    assertThat(items).allMatch(item -> item.source().equals("Dev.to"));
                    assertThat(items).allMatch(item -> item.url() != null);
                    assertThat(items).allMatch(item -> item.publishedAt() != null);
                })
                .verifyComplete();
    }
}

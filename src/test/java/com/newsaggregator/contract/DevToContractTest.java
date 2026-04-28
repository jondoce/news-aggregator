package com.newsaggregator.contract;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.test.StepVerifier;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

@Tag("contract")
class DevToContractTest {

    private static final WebClient webClient = WebClient.builder()
            .baseUrl("https://dev.to")
            .defaultHeader("User-Agent", "NewsAggregator/1.0 (contract test)")
            .build();

    @Test
    void devToApi_shouldExposeRequiredFields() {
        StepVerifier.create(
                webClient.get()
                        .uri("/api/articles?tag=javascript&per_page=1")
                        .retrieve()
                        .bodyToFlux(JsonNode.class)
                        .next()
        )
        .assertNext(article -> {
            // Verify required fields still exist
            assertThat(article.has("title")).as("field 'title' is missing").isTrue();
            assertThat(article.has("url")).as("field 'url' is missing").isTrue();
            assertThat(article.has("published_at")).as("field 'published_at' is missing").isTrue();
            assertThat(article.has("positive_reactions_count")).as("field 'positive_reactions_count' is missing").isTrue();

            // Verify field types match what DevToClient expects
            assertThat(article.get("title").isTextual()).as("'title' must be a String").isTrue();
            assertThat(article.get("url").isTextual()).as("'url' must be a String").isTrue();
            assertThat(article.get("positive_reactions_count").isInt()).as("'positive_reactions_count' must be an int").isTrue();

            // Verify published_at is parseable as an ISO 8601 Instant
            String publishedAt = article.get("published_at").asText();
            assertThatCode(() -> Instant.parse(publishedAt))
                    .as("'published_at' is not a valid Instant: " + publishedAt)
                    .doesNotThrowAnyException();
        })
        .verifyComplete();
    }
}

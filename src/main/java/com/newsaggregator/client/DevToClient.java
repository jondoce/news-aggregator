package com.newsaggregator.client;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.newsaggregator.model.NewsItem;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.github.resilience4j.reactor.retry.RetryOperator;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.retry.RetryRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;

import java.time.Instant;

@Component
public class DevToClient implements NewsSource {

    private static final Logger log = LoggerFactory.getLogger(DevToClient.class);
    private static final String BASE_URL = "https://dev.to";

    private final WebClient webClient;
    private final CircuitBreaker circuitBreaker;
    private final Retry retry;

    @org.springframework.beans.factory.annotation.Autowired
    public DevToClient(WebClient.Builder builder,
                       CircuitBreakerRegistry cbRegistry,
                       RetryRegistry retryRegistry) {
        this(builder, BASE_URL, cbRegistry.circuitBreaker("devto"), retryRegistry.retry("devto"));
    }

    // Package-private constructor for tests: allows injecting MockWebServer URL
    DevToClient(WebClient.Builder builder, String baseUrl) {
        this(builder, baseUrl,
                CircuitBreaker.ofDefaults("devto-test"),
                Retry.of("devto-test", RetryConfig.custom().maxAttempts(1).build()));
    }

    private DevToClient(WebClient.Builder builder,
                        String baseUrl,
                        CircuitBreaker circuitBreaker, Retry retry
    ) {
        this.webClient = builder.baseUrl(baseUrl).build();
        this.circuitBreaker = circuitBreaker;
        this.retry = retry;
    }

    @Override
    public String name() { return "Dev.to"; }

    @Override
    public Flux<NewsItem> fetch(int limit) {
        return webClient.get()
                .uri("/api/articles?tag=javascript&per_page={limit}&top=1", limit)
                .retrieve()
                .bodyToFlux(DevToArticle.class)
                .map(article -> new NewsItem(
                        article.title(),
                        article.url(),
                        "Dev.to",
                        Instant.parse(article.publishedAt()),
                        article.positiveReactionsCount()
                ))
                .transformDeferred(RetryOperator.of(retry))
                .transformDeferred(CircuitBreakerOperator.of(circuitBreaker));
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record DevToArticle(
            @JsonProperty("title") String title,
            @JsonProperty("url") String url,
            @JsonProperty("published_at") String publishedAt,
            @JsonProperty("positive_reactions_count") int positiveReactionsCount
    ) {}
}

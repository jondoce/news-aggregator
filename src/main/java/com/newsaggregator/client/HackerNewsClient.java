package com.newsaggregator.client;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.newsaggregator.model.NewsItem;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.github.resilience4j.reactor.retry.RetryOperator;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Instant;

@Component
public class HackerNewsClient implements NewsSource {

    private static final Logger log = LoggerFactory.getLogger(HackerNewsClient.class);
    private static final String BASE_URL = "https://hacker-news.firebaseio.com";

    private final WebClient webClient;
    private final CircuitBreaker circuitBreaker;
    private final Retry retry;

    public HackerNewsClient(WebClient.Builder builder,
                             CircuitBreakerRegistry cbRegistry,
                             RetryRegistry retryRegistry) {
        this.webClient = builder.baseUrl(BASE_URL).build();
        this.circuitBreaker = cbRegistry.circuitBreaker("hackernews");
        this.retry = retryRegistry.retry("hackernews");
    }

    @Override
    public String name() { return "HackerNews"; }

    @Override
    public Flux<NewsItem> fetch(int limit) {
        return webClient.get()
                .uri("/v0/topstories.json")
                .retrieve()
                .bodyToMono(Long[].class)
                .flatMapMany(ids -> Flux.fromArray(ids).take(limit))
                .flatMap(id -> fetchItem(id).onErrorResume(e -> Mono.empty()))
                .filter(item -> item.url() != null && !item.url().isBlank())
                .transformDeferred(RetryOperator.of(retry))
                .transformDeferred(CircuitBreakerOperator.of(circuitBreaker));
    }

    private Mono<NewsItem> fetchItem(long id) {
        return webClient.get()
                .uri("/v0/item/{id}.json", id)
                .retrieve()
                .bodyToMono(HnItem.class)
                .map(item -> new NewsItem(
                        item.title(),
                        item.url(),
                        "HackerNews",
                        Instant.ofEpochSecond(item.time()),
                        item.score()
                ));
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record HnItem(
            @JsonProperty("id") long id,
            @JsonProperty("title") String title,
            @JsonProperty("url") String url,
            @JsonProperty("time") long time,
            @JsonProperty("score") int score,
            @JsonProperty("type") String type
    ) {}
}

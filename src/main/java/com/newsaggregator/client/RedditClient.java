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

import java.time.Instant;
import java.util.List;

@Component
public class RedditClient implements NewsSource {

    private static final Logger log = LoggerFactory.getLogger(RedditClient.class);
    private static final String BASE_URL = "https://www.reddit.com";
    private static final String SUBREDDIT = "technology";

    private final WebClient webClient;
    private final CircuitBreaker circuitBreaker;
    private final Retry retry;

    public RedditClient(WebClient.Builder builder,
                        CircuitBreakerRegistry cbRegistry,
                        RetryRegistry retryRegistry) {
        this.webClient = builder.baseUrl(BASE_URL).build();
        this.circuitBreaker = cbRegistry.circuitBreaker("reddit");
        this.retry = retryRegistry.retry("reddit");
    }

    @Override
    public String name() { return "Reddit"; }

    @Override
    public Flux<NewsItem> fetch(int limit) {
        return webClient.get()
                .uri("/r/{subreddit}/hot.json?limit={limit}", SUBREDDIT, limit)
                .retrieve()
                .bodyToMono(RedditResponse.class)
                .flatMapMany(response -> Flux.fromIterable(response.data().children()))
                .filter(child -> !child.data().isSelf())
                .map(child -> {
                    RedditPost post = child.data();
                    return new NewsItem(
                            post.title(),
                            "https://www.reddit.com" + post.permalink(),
                            "Reddit/r/" + SUBREDDIT,
                            Instant.ofEpochSecond((long) post.createdUtc()),
                            post.score()
                    );
                })
                .transformDeferred(RetryOperator.of(retry))
                .transformDeferred(CircuitBreakerOperator.of(circuitBreaker));
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    record RedditResponse(@JsonProperty("data") RedditData data) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    record RedditData(@JsonProperty("children") List<RedditChild> children) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    record RedditChild(@JsonProperty("data") RedditPost data) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    record RedditPost(
            @JsonProperty("title") String title,
            @JsonProperty("url") String url,
            @JsonProperty("created_utc") double createdUtc,
            @JsonProperty("score") int score,
            @JsonProperty("permalink") String permalink,
            @JsonProperty("is_self") boolean isSelf
    ) {}
}

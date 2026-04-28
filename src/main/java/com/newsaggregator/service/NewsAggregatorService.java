package com.newsaggregator.service;

import com.newsaggregator.client.NewsSource;
import com.newsaggregator.model.NewsItem;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.util.Comparator;
import java.util.List;

@Service
public class NewsAggregatorService {

    private static final Logger log = LoggerFactory.getLogger(NewsAggregatorService.class);

    private final List<NewsSource> sources;

    // Spring automatically injects all @Component beans that implement NewsSource.
    // Adding a new source = create a new @Component, this service does not change.
    public NewsAggregatorService(List<NewsSource> sources) {
        this.sources = sources;
    }

    public Flux<NewsItem> fetchAllNews(int limitPerSource) {
        List<Flux<NewsItem>> sourceFluxes = sources.stream()
                .map(source -> source.fetch(limitPerSource)
                        .onErrorResume(e -> {
                            log.warn("{} source failed: {}", source.name(), e.getMessage());
                            return Flux.empty();
                        }))
                .toList();

        return Flux.merge(sourceFluxes)
                .collectSortedList(Comparator.comparing(NewsItem::publishedAt).reversed())
                .flatMapMany(Flux::fromIterable);
    }

}

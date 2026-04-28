package com.newsaggregator.client;

import com.newsaggregator.model.NewsItem;
import reactor.core.publisher.Flux;

public interface NewsSource {
    Flux<NewsItem> fetch(int limit);
    String name();
}

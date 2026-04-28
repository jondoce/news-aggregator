package com.newsaggregator.controller;

import com.newsaggregator.model.NewsItem;
import com.newsaggregator.service.NewsAggregatorService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api/news")
public class NewsController {

    private final NewsAggregatorService service;

    public NewsController(NewsAggregatorService service) {
        this.service = service;
    }

    @GetMapping(produces = MediaType.APPLICATION_JSON_VALUE)
    public Flux<NewsItem> getNews(
            @RequestParam(defaultValue = "10") int limit,
            @RequestParam(required = false) String source) {

        int cappedLimit = Math.min(limit, 25);

        Flux<NewsItem> news = service.fetchAllNews(cappedLimit);

        if (source != null && !source.isBlank()) {
            news = news.filter(item -> item.source().toLowerCase().contains(source.toLowerCase()));
        }

        return news;
    }
}

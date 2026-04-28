package com.newsaggregator.model;

import java.time.Instant;

public record NewsItem(
        String title,
        String url,
        String source,
        Instant publishedAt,
        int score
) {}

# News Aggregator

A reactive REST API that fetches tech news simultaneously from three sources and returns a unified list sorted by date.

Built with **Spring WebFlux** as a learning project to explore reactive programming patterns.

## What it does

- Queries HackerNews, Reddit (`r/technology`) and Dev.to in parallel
- Combines all results using `Flux.merge()`
- Returns a single list sorted by date (newest first)
- Handles source failures independently — if one source is down, the others still respond

## Tech stack

- Java 21
- Spring Boot 3.4 + WebFlux (Reactor Netty)
- Resilience4j — Circuit Breaker + Retry
- JUnit 5 + MockWebServer — unit and contract tests

## Running the app

```bash
mvn spring-boot:run
```

API available at `http://localhost:8080`.

## Endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/news` | Fetch news from all sources |
| GET | `/actuator/health` | Application health including circuit breaker states |

### Query parameters

| Parameter | Default | Description |
|-----------|---------|-------------|
| `limit` | `10` | Number of articles per source (max 25) |
| `source` | — | Filter by source: `HackerNews`, `Reddit`, `Dev.to` |

### Examples

```bash
# All sources, 10 articles each
curl http://localhost:8080/api/news

# Only HackerNews, 5 articles
curl "http://localhost:8080/api/news?limit=5&source=HackerNews"

# All sources, 25 articles each
curl "http://localhost:8080/api/news?limit=25"
```

### Response

```json
[
  {
    "title": "An open-source alternative to AirDrop",
    "url": "https://github.com/localsend/localsend",
    "source": "HackerNews",
    "publishedAt": "2026-04-28T11:54:20Z",
    "score": 37
  }
]
```

## Architecture

```
NewsController
    └── NewsAggregatorService
            └── Flux.merge()
                    ├── HackerNewsClient  (Circuit Breaker + Retry)
                    ├── RedditClient      (Circuit Breaker + Retry)
                    └── DevToClient       (Circuit Breaker + Retry)
```

Each client implements the `NewsSource` interface. Adding a new source requires only creating a new `@Component` — the service discovers it automatically via Spring dependency injection.

## Resilience

Each source has an independent Circuit Breaker and Retry configured via `application.yml`:

| Mechanism | Behavior |
|-----------|----------|
| **Retry** | Up to 3 attempts with exponential backoff (1s, 2s, 4s) |
| **Circuit Breaker** | Opens after >50% failure rate over last 5 calls |
| **Open state** | Fails fast for 30s, then probes with 2 test calls |
| **Fallback** | Failed source returns empty, other sources continue |

Circuit breaker states are visible at `/actuator/health`.

## Running tests

```bash
# Unit tests
mvn test

# Contract tests (real HTTP calls to external APIs)
mvn test -Pcontract
```

### Test strategy

- **Unit tests** (`DevToClientTest`) — use `MockWebServer` to simulate API responses without hitting the network
- **Contract tests** (`DevToContractTest`) — make real HTTP calls to verify the external API response structure has not changed

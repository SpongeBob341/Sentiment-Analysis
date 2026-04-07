# Reddit Sentiment Analysis

A real-time sentiment analysis pipeline that collects Reddit posts, processes them with a transformer model, and displays results on a React dashboard.

## Architecture

```
Reddit API → Collector → Kafka → FastAPI (HuggingFace) → PostgreSQL (historical)
                                                        → Redis (live feed)
                                                              ↓
                                                       React Frontend
```

- **Collector** — fetches Reddit posts via PRAW and produces them to a Kafka topic
- **FastAPI backend** — consumes Kafka messages, runs sentiment analysis using HuggingFace `transformers`, writes to PostgreSQL (cold path) and Redis (hot path)
- **React frontend** — displays a live feed (polled from Redis every 5s) and historical data (from PostgreSQL)

## Prerequisites

- Docker & Docker Compose
- A Reddit account with an API app ([create one here](https://www.reddit.com/prefs/apps))

## Setup

1. Clone the repo:
   ```bash
   git clone https://github.com/YOUR_USERNAME/Sentiment-Analysis.git
   cd Sentiment-Analysis
   ```

2. Copy the example env file and fill in your credentials:
   ```bash
   cp .env.example .env
   ```

   | Variable | Description |
   |---|---|
   | `REDDIT_CLIENT_ID` | Your Reddit app client ID |
   | `REDDIT_CLIENT_SECRET` | Your Reddit app client secret |
   | `REDDIT_USER_AGENT` | A unique user agent string (e.g. `MyApp:v1.0 (by /u/username)`) |
   | `REDDIT_USER` | Your Reddit username |
   | `REDDIT_PASSWORD` | Your Reddit password |
   | `POSTGRES_DB` | PostgreSQL database name |
   | `POSTGRES_USER` | PostgreSQL username |
   | `POSTGRES_PASSWORD` | PostgreSQL password |
   | `DATABASE_URL` | Full connection string (must match above) |

3. Start all services:
   ```bash
   docker compose up --build
   ```

4. Open the frontend at [http://localhost:3000](http://localhost:3000)

## Services

| Service | Port | Description |
|---|---|---|
| FastAPI | 8000 | REST API + Kafka consumer |
| React | 3000 | Frontend dashboard |
| PostgreSQL | 5432 | Historical post storage |
| Redis | 6379 | Live feed cache (last 100 posts) |
| Kafka | 9093 | Message broker |
| Zookeeper | 2181 | Kafka coordination |

## API Endpoints

| Endpoint | Description |
|---|---|
| `GET /api/live` | Last 100 processed posts from Redis |
| `GET /reddit-sentiment` | All historical posts from PostgreSQL |

## Tech Stack

- **Backend:** FastAPI, SQLAlchemy, HuggingFace Transformers, PRAW, confluent-kafka, Redis
- **Frontend:** React
- **Infrastructure:** Docker Compose, PostgreSQL, Redis, Apache Kafka

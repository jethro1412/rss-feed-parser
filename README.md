# rss-feed-parser

Lightweight Go CLI that polls multiple RSS/Atom feeds and pushes new items to a Discord or webhook-compatible endpoint. Zero external Go dependencies; runs in a `scratch` container under ~10 MB RAM.

## Configure

```bash
cp .env.example .env
# Edit .env and set FEED_URLS and WEBHOOK_URL
```

## Deploy with Docker Compose

```bash
docker compose up -d --build
```

Check logs:

```bash
docker compose logs -f rss-feed-parser
```

Test once without posting (dry run):

```bash
docker compose run --rm rss-feed-parser -once -dry-run
```

## Run CLI Locally

```bash
go run . -once -dry-run
go run . -env .env
```

CLI flags:
- `-env <path>`: path to `.env` file (default `.env`)
- `-once`: poll all feeds once and exit
- `-dry-run`: print matching items without calling the webhook or updating state

## Environment Variables

| Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `FEED_URLS` | Yes | - | Comma-separated feed URLs (RSS 2.0, Atom 1.0, RDF) |
| `WEBHOOK_URL` | Yes | - | Discord or webhook-compatible HTTP(S) URL |
| `WEBHOOK_FORMAT` | No | `discord` | `discord` (embeds), `plain` (`content`/`text`), or `json` |
| `WEBHOOK_USERNAME` | No | `RSS Bot` | Bot display name for `discord` format |
| `POLL_INTERVAL` | No | `15m` | Poll interval (`5m`, `15m`, `1h`) |
| `INITIAL_POST_LIMIT` | No | `1` | Items posted per feed on first run (`0` = seed silently) |
| `HTTP_TIMEOUT` | No | `15s` | HTTP client timeout |
| `STATE_FILE` | No | `/data/seen.json` | JSON file storing seen item IDs |

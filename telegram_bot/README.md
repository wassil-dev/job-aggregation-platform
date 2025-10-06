# Telegram Bot Service

FastAPI-based Telegram bot for sending job notifications.

## What It Does

The bot monitors the PostgreSQL data warehouse for new job postings and automatically sends notifications to subscribed users based on their preferences (keywords, locations, salary range, etc.).

## Features

- Job notification subscriptions
- Filter by keywords, location, salary
- Daily/instant notification modes
- User preference management

## Architecture

```
telegram_bot/
├── main.py              # FastAPI application
├── bot/                 # Bot handlers
├── database/            # DB connection and queries
├── requirements.txt
└── Dockerfile
```

## How It Works

1. Users subscribe via Telegram commands
2. Set their job preferences (keywords, locations, etc.)
3. Bot periodically checks for new jobs in the database
4. Sends notifications for matching jobs
5. Users can update preferences or unsubscribe anytime

## Setup

Get a bot token from @BotFather on Telegram, then add to `.env`:

```env
TELEGRAM_BOT_TOKEN=your-token-here
```

Start the service:
```bash
docker compose up -d telegram-bot
```

## API Endpoints

- `GET /health` - Health check
- `POST /webhook` - Telegram webhook endpoint

## Environment Variables

- `TELEGRAM_BOT_TOKEN` - Bot token from BotFather
- `DWH_DATABASE_URL` - PostgreSQL connection string
- `FASTAPI_HOST` - Host to bind (default: 0.0.0.0)
- `FASTAPI_PORT` - Port to listen on (default: 8000)

## Development

For local development without Docker:

```bash
cd telegram_bot
pip install -r requirements.txt
python main.py
```

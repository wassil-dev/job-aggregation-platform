# Telegram Bot Service

FastAPI-based Telegram bot for querying the job data warehouse.

## Features

- Natural language job search
- Real-time queries to PostgreSQL DWH
- Company and location filters
- Salary range filtering
- Job alerts and notifications

## Structure

```
telegram_bot/
├── main.py              # FastAPI application
├── bot/
│   ├── handlers.py      # Telegram bot handlers
│   ├── commands.py      # Bot commands
│   └── keyboards.py     # Interactive keyboards
├── database/
│   ├── models.py        # SQLAlchemy models
│   ├── queries.py       # Database queries
│   └── connection.py    # DB connection
├── requirements.txt     # Python dependencies
└── Dockerfile          # Container image
```

## Commands

- `/start` - Welcome message
- `/search <keyword>` - Search jobs
- `/companies` - List top companies
- `/locations` - Popular job locations
- `/stats` - Market statistics
- `/alerts` - Set up job alerts
- `/help` - Show help

## Example Usage

```
User: /search data engineer remote
Bot: 🔍 Found 45 jobs matching "data engineer remote"

📌 Senior Data Engineer @ TechCorp
   📍 Remote
   💰 $120k - $150k
   🔗 Apply: https://...

📌 Data Engineer @ CloudSoft
   📍 Remote
   💰 $100k - $130k
   🔗 Apply: https://...

[Show more...] button
```

## Setup

1. Create bot with @BotFather on Telegram
2. Get bot token
3. Add to `.env`:
   ```
   TELEGRAM_BOT_TOKEN=your-token-here
   ```
4. Start service:
   ```bash
   docker compose up -d telegram-bot
   ```

## API Endpoints

- `GET /health` - Health check
- `POST /webhook` - Telegram webhook
- `GET /stats` - System statistics
- `POST /alerts` - Manage alerts

## Production Deployment

For production:
- Use webhook instead of polling
- Add rate limiting
- Implement user authentication
- Add caching layer (Redis)
- Set up monitoring

## Note

This is a demonstration of the architecture. In production, you would:
- Implement proper error handling
- Add user session management
- Implement analytics tracking
- Add more sophisticated NLP for search
- Integrate with ML models for job recommendations

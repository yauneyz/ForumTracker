# Forum Tracker

A configurable data collection system for tracking forum post metrics over time. Designed for data science analysis of post lifecycle, engagement patterns, and success distributions across different forum platforms.

## Features

- **Multi-site support**: Hacker News and Reddit (extensible architecture)
- **Time-series data collection**: Track upvotes, comments, and engagement over time
- **Intelligent scheduling**: Activity-based update frequencies
- **Rate limiting**: Respects robots.txt and API rate limits
- **Data storage**: SQLite for operational data, Parquet for time-series analysis
- **Data analysis ready**: Direct integration with DuckDB and pandas

## Quick Start

### 1. Installation

```bash
# Clone or copy the ForumTracker directory
cd ForumTracker

# Install dependencies
pip install -r requirements.txt
```

### 2. Configuration

For Hacker News (works out of the box):
```bash
# Use default configuration
python src/main.py setup
```

For Reddit (requires API credentials):
```bash
# Set environment variables
export REDDIT_CLIENT_ID="your_client_id"
export REDDIT_CLIENT_SECRET="your_client_secret"

# Enable Reddit in config/settings.yaml
# Change reddit.enabled from false to true
```

### 3. Test Configuration

```bash
# Test all enabled sites
python src/main.py test

# Test specific site
python src/main.py test --site hackernews
```

### 4. Start Tracking

```bash
# Start with default config
python src/main.py run

# Use custom config
python src/main.py run --config my_config.yaml
```

## Architecture Overview

### Data Flow

1. **Discovery Phase**: Finds new posts to track from site frontpages
2. **Tracking Phase**: Updates metrics for existing posts based on activity
3. **Storage**: 
   - SQLite: Tracks which posts to monitor and scheduling
   - Parquet: Stores timestamped metrics for analysis
4. **Cleanup Phase**: Retires old/inactive posts

### Components

- **Scrapers**: Site-specific adapters (Hacker News, Reddit)
- **Post Manager**: SQLite database for operational metadata
- **Data Writer**: Parquet files for time-series data
- **Scheduler**: Coordinates discovery, tracking, and cleanup
- **Rate Limiters**: Ensures respectful scraping

## Configuration

Main configuration in `config/settings.yaml`:

```yaml
# Timing (seconds)
timing:
  discovery_interval: 1800  # Find new posts every 30 min
  tracking_interval: 300    # Update posts every 5 min
  cleanup_interval: 3600    # Cleanup every hour

# Threading
threading:
  discovery_workers: 2      # Concurrent site discovery
  tracking_workers: 4       # Concurrent post updates

# Post lifecycle
lifecycle:
  max_tracking_age_days: 30 # Stop tracking after 30 days
  min_activity_threshold: 1 # Retire low-activity posts
```

Site-specific configs in `config/site_configs/`:
- `hackernews.yaml`: Hacker News API settings
- `reddit.yaml`: Reddit API and subreddit settings

## Usage Examples

### Running the Tracker

```bash
# Basic usage
python src/main.py run

# Background/daemon mode
python src/main.py run --daemon

# With custom config
python src/main.py run --config my_settings.yaml
```

### Monitoring

```bash
# Check status
python src/main.py status

# Detailed statistics
python src/main.py stats

# JSON output for scripting
python src/main.py status --json
```

### Data Export

```bash
# Export last 7 days as CSV
python src/main.py export

# Export specific site as Parquet
python src/main.py export --site hackernews --format parquet

# Export custom date range
python src/main.py export --days 30 --output analysis_data.csv
```

## Data Analysis

The system outputs data in formats ready for analysis:

### Using DuckDB

```python
import duckdb

# Connect to parquet data
conn = duckdb.connect()
conn.execute("CREATE VIEW posts AS SELECT * FROM 'data/parquet/*.parquet'")

# Analyze post success patterns
result = conn.execute("""
    SELECT 
        site,
        title,
        MAX(score) as peak_score,
        MAX(comment_count) as peak_comments,
        COUNT(*) as data_points
    FROM posts 
    WHERE created_at >= '2024-01-01'
    GROUP BY site, post_id, title
    ORDER BY peak_score DESC
    LIMIT 10
""").fetchall()
```

### Using Pandas

```python
import pandas as pd

# Load data
df = pd.read_parquet('data/parquet/')

# Analyze score evolution
post_evolution = df.groupby(['site', 'post_id']).apply(
    lambda x: x.sort_values('timestamp').reset_index(drop=True)
)

# Calculate engagement velocity
df['score_velocity'] = df.groupby(['site', 'post_id'])['score'].diff()
df['time_diff'] = df.groupby(['site', 'post_id'])['timestamp'].diff()
df['hourly_score_rate'] = df['score_velocity'] / (df['time_diff'].dt.total_seconds() / 3600)
```

### Typical Analysis Questions

1. **Post Lifecycle**: How do upvotes/comments evolve over time?
2. **Success Patterns**: What distinguishes top posts from typical ones?
3. **Platform Differences**: How do HN and Reddit engagement patterns differ?
4. **Timing Effects**: When is the best time to post?
5. **Velocity Analysis**: Which posts gain momentum fastest?

## File Structure

```
ForumTracker/
├── config/
│   ├── settings.yaml           # Main configuration
│   └── site_configs/
│       ├── hackernews.yaml     # Hacker News settings
│       └── reddit.yaml         # Reddit settings
├── src/
│   ├── core/
│   │   ├── config.py           # Configuration management
│   │   ├── post_manager.py     # SQLite database manager
│   │   ├── data_writer.py      # Parquet data writer
│   │   └── scheduler.py        # Main coordinator
│   ├── scrapers/
│   │   ├── base.py             # Base scraper classes
│   │   ├── hackernews.py       # Hacker News scraper
│   │   └── reddit.py           # Reddit scraper
│   ├── utils/
│   │   ├── rate_limiter.py     # Rate limiting utilities
│   │   └── robots.py           # robots.txt compliance
│   └── main.py                 # CLI entry point
├── data/
│   ├── posts.db                # SQLite tracking database
│   ├── parquet/                # Time-series data
│   └── logs/                   # Application logs
└── requirements.txt
```

## Reddit Setup

To track Reddit data:

1. Create a Reddit app at https://www.reddit.com/prefs/apps
2. Choose "script" type application
3. Set environment variables:
   ```bash
   export REDDIT_CLIENT_ID="your_14_char_client_id"
   export REDDIT_CLIENT_SECRET="your_27_char_secret"
   ```
4. Enable Reddit in `config/settings.yaml`
5. Configure subreddits in `config/site_configs/reddit.yaml`

## Advanced Configuration

### Custom Rate Limiting

```yaml
rate_limiting:
  default_rpm: 60           # Requests per minute
  burst_size: 10           # Burst capacity
  respect_robots_txt: true # Honor robots.txt crawl delays
```

### Activity-Based Scheduling

Posts are updated based on their activity level:
- High activity posts: Every 5 minutes
- Medium activity: Every 10-20 minutes  
- Low activity: Every 1-2 hours
- Very old posts: Every 4-24 hours

### Data Retention

```yaml
lifecycle:
  max_tracking_age_days: 30    # Stop tracking old posts
  min_activity_threshold: 1    # Retire inactive posts
```

## Troubleshooting

### Common Issues

1. **Rate limiting errors**: Increase crawl delays in site configs
2. **Reddit authentication fails**: Check client ID/secret environment variables
3. **Database locked**: Ensure only one instance is running
4. **Missing data**: Check logs in `data/logs/`

### Debug Mode

```bash
# Enable verbose logging
python src/main.py run --verbose

# Test individual components
python src/main.py test --site hackernews
```

## Contributing

To add a new site:

1. Create scraper class inheriting from `BaseScraper`
2. Implement required methods: `discover_posts()`, `fetch_post_data()`
3. Add site configuration file
4. Register scraper in `scheduler.py`

## License

This project is intended for research and educational purposes. Please respect the terms of service of the sites you scrape and their rate limiting requirements.
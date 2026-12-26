# job-platform-crawler

Scrapy crawler of the Vietnam Job Platform: collects job postings from `vieclam.gov.vn`, stores them in PostgreSQL and publishes them on the `job-events` Kafka topic for search-svc.

## Run

Prerequisites: Python 3.12+, PostgreSQL, Kafka, and Elasticsearch with the `jobs` index (created by search-svc).

```bash
python -m venv .venv && . .venv/Scripts/activate    # Linux/macOS: . .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env                                # never commit .env
python scripts/check_connectivity.py
scrapy crawl vieclam -s MAX_PAGES=10
```

`python scripts/seed_loader.py` loads the sample jobs in `seed/jobs.json` into PostgreSQL and Elasticsearch without crawling.

## Test

```bash
mise run verify            # ruff + pytest, no services needed
scrapy check vieclam -s "ITEM_PIPELINES={}"    # spider contracts against the live site
```

## Configuration

| Variable | Purpose |
|----------|---------|
| `CRAWLER_TARGET`, `CRAWLER_API_BASE` | Source site and its JSON API. Required. |
| `DATABASE_URL_CRAWLER` | PostgreSQL database for `crawled_jobs`. |
| `KAFKA_BOOTSTRAP_SERVERS` | Publishing is skipped when unset. |
| `ELASTICSEARCH_URL` | Index check before publishing and seed loading. |

Crawl limits and logging: `.env.example`.

## More

- [Full stack](https://github.com/dut-pbl6-2026/job-platform-infra#readme)
- [Requirements](https://github.com/dut-pbl6-2026/job-platform-docs/blob/main/docs/srs/en/3-must-have-fr.md)

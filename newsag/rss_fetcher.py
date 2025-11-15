#!/usr/bin/env python3
"""
rss_engine.py

Single-file RSS aggregation engine with:
- ETag / Last-Modified caching
- multi-field snippet extraction + HTML cleaning
- polite delays and User-Agent
- deduplication and JSON output
- logging and optional scheduling (APScheduler)

Usage:
    python rss_engine.py           # run one-shot fetch
    python rss_engine.py --serve   # run as a scheduler (default: every 24 hours)
"""

import json
import time
import hashlib
import logging
import argparse
from datetime import datetime
from pathlib import Path

import requests
import feedparser
from bs4 import BeautifulSoup

# -----------------------------
# CONFIG
# -----------------------------
FEEDS_FILE = "feeds.json"
OUTPUT_FILE = "news_data.json"
CACHE_FILE = "cache.json"
LOG_FILE = "fetch.log"

USER_AGENT = "EduNewsBot/1.0 (+https://myedu.news/botinfo)".strip()
REQUEST_TIMEOUT = 15  # seconds
POLITE_DELAY = 1.0    # seconds between feed requests
SCHEDULE_INTERVAL_HOURS = 24  # for scheduler

# -----------------------------
# Logging setup
# -----------------------------
logger = logging.getLogger("rss_engine")
logger.setLevel(logging.INFO)
formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")

fh = logging.FileHandler(LOG_FILE)
fh.setLevel(logging.INFO)
fh.setFormatter(formatter)
logger.addHandler(fh)

ch = logging.StreamHandler()
ch.setLevel(logging.INFO)
ch.setFormatter(formatter)
logger.addHandler(ch)

# -----------------------------
# Helpers: file load/save
# -----------------------------
def load_json(path, default):
    p = Path(path)
    if not p.exists():
        return default
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception as e:
        logger.warning(f"Failed to load JSON {path}: {e}")
        return default

def save_json(path, obj):
    Path(path).write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")

# -----------------------------
# ETag / Last-Modified cache
# -----------------------------
def load_cache():
    return load_json(CACHE_FILE, {})

def save_cache(cache):
    save_json(CACHE_FILE, cache)

# -----------------------------
# Utility: clean HTML -> text
# -----------------------------
def clean_html(html_text):
    if not html_text:
        return ""
    soup = BeautifulSoup(html_text, "html.parser")
    # remove scripts/styles
    for tag in soup(["script", "style", "noscript"]):
        tag.decompose()
    text = soup.get_text(separator=" ", strip=True)
    # collapse whitespace
    return " ".join(text.split())

# -----------------------------
# Extract snippet robustly from feed entry
# -----------------------------
def extract_snippet(entry):
    # Common RSS fields in precedence order
    fields = []
    if "summary" in entry and entry.get("summary"):
        fields.append(entry.get("summary"))
    if "description" in entry and entry.get("description"):
        fields.append(entry.get("description"))
    if "content" in entry and entry.get("content"):
        try:
            # content may be a list of dicts
            c = entry["content"]
            if isinstance(c, list) and len(c) > 0 and isinstance(c[0], dict):
                fields.append(c[0].get("value", ""))
            elif isinstance(c, dict):
                fields.append(c.get("value", ""))
        except Exception:
            pass
    # summary_detail value
    sd = entry.get("summary_detail", {})
    if sd and sd.get("value"):
        fields.append(sd.get("value"))

    # try tags or other fields
    if not fields and entry.get("tags"):
        try:
            tags = [t.get("term", "") for t in entry.get("tags", [])]
            fields.append(" ".join(tags))
        except Exception:
            pass

    # clean and return first non-empty
    for raw in fields:
        cleaned = clean_html(raw)
        if cleaned:
            # trim to reasonable snippet
            return cleaned[:400]  # change length as needed

    # fallback empty string
    return ""

# -----------------------------
# Parse date to ISO if possible
# -----------------------------
def parse_published(entry):
    # feedparser may provide published_parsed (time.struct_time)
    dt = None
    if entry.get("published_parsed"):
        try:
            # convert struct_time -> ISO 8601
            t = entry["published_parsed"]
            dt = datetime.utcfromtimestamp(time.mktime(t)).isoformat() + "Z"
        except Exception:
            dt = None
    else:
        # maybe a raw published string present
        raw = entry.get("published") or entry.get("updated") or ""
        if raw:
            # keep raw if parsing fails
            dt = raw
    return dt

# -----------------------------
# Hash for deduplication
# -----------------------------
def article_hash(title, link):
    key = (title or "") + "|" + (link or "")
    return hashlib.md5(key.encode("utf-8")).hexdigest()

# -----------------------------
# Fetch feed with ETag support
# -----------------------------
def fetch_feed_with_cache(feed_url, cache):
    headers = {"User-Agent": USER_AGENT}
    meta = cache.get(feed_url, {})
    if meta.get("etag"):
        headers["If-None-Match"] = meta.get("etag")
    if meta.get("last_modified"):
        headers["If-Modified-Since"] = meta.get("last_modified")

    try:
        logger.info(f"Requesting feed: {feed_url}")
        resp = requests.get(feed_url, headers=headers, timeout=REQUEST_TIMEOUT)
    except Exception as e:
        logger.error(f"Network error for {feed_url}: {e}")
        return None, None  # signal failure

    # 304 -> not modified
    if resp.status_code == 304:
        logger.info(f"No update (304) for {feed_url}")
        # update last_checked timestamp
        meta["last_checked"] = datetime.utcnow().isoformat() + "Z"
        cache[feed_url] = meta
        return [], cache

    # non-200 -> warn and try to parse body if available
    if resp.status_code != 200:
        logger.warning(f"Non-200 ({resp.status_code}) for {feed_url}. Attempting to parse anyway.")
        content = resp.content
    else:
        content = resp.content

    # update cache values if present
    if "ETag" in resp.headers:
        meta["etag"] = resp.headers.get("ETag")
    if "Last-Modified" in resp.headers:
        meta["last_modified"] = resp.headers.get("Last-Modified")
    meta["last_checked"] = datetime.utcnow().isoformat() + "Z"

    # parse feed via feedparser from bytes
    parsed = feedparser.parse(content)
    feed_title = parsed.feed.get("title", feed_url)
    entries = []
    for entry in parsed.entries:
        title = (entry.get("title") or "").strip()
        link = (entry.get("link") or "").strip()
        snippet = extract_snippet(entry)
        published = parse_published(entry)
        entries.append({
            "title": title,
            "snippet": snippet,
            "link": link,
            "source": feed_title,
            "published": published
        })

    cache[feed_url] = meta
    return entries, cache

# -----------------------------
# Orchestrator: fetch all feeds, dedupe, save
# -----------------------------
def run_once(feeds_file=FEEDS_FILE, output_file=OUTPUT_FILE):
    feeds_list = load_json(feeds_file, [])
    if not feeds_list:
        logger.error(f"No feeds found in {feeds_file}. Please add feed URLs.")
        return

    cache = load_cache()
    all_articles = []
    seen_hashes = set()

    for idx, feed_url in enumerate(feeds_list, 1):
        # ensure URL scheme
        if not feed_url.startswith("http"):
            feed_url = "https://" + feed_url.lstrip("/")

        try:
            entries, cache = fetch_feed_with_cache(feed_url, cache)
            if entries is None:
                logger.warning(f"Skipping feed due to fetch failure: {feed_url}")
            else:
                logger.info(f"Fetched {len(entries)} entries from {feed_url}")
                for art in entries:
                    # deduplicate by link (if no link, by title)
                    h = article_hash(art.get("title", ""), art.get("link", ""))
                    if h in seen_hashes:
                        continue
                    seen_hashes.add(h)
                    all_articles.append(art)
        except Exception as e:
            logger.exception(f"Error processing feed {feed_url}: {e}")

        # polite delay between feed requests
        if idx < len(feeds_list):
            time.sleep(POLITE_DELAY)

    # sort by published date if possible (entries with ISO strings bubble up)
    def sort_key(a):
        p = a.get("published") or ""
        return p
    all_articles.sort(key=sort_key, reverse=True)

    # save results and cache
    save_json(output_file, all_articles)
    save_cache(cache)
    logger.info(f"Saved {len(all_articles)} articles to {output_file}")

# -----------------------------
# Scheduler wrapper (APScheduler)
# -----------------------------
def run_scheduler(hours=SCHEDULE_INTERVAL_HOURS):
    try:
        from apscheduler.schedulers.blocking import BlockingScheduler
    except ImportError:
        logger.error("APScheduler is not installed. Run 'pip install apscheduler' to use scheduler.")
        return

    sched = BlockingScheduler()
    logger.info(f"Starting scheduler: run every {hours} hours.")
    # Run once immediately, then every `hours`
    run_once()
    sched.add_job(run_once, 'interval', hours=hours, next_run_time=datetime.utcnow())
    try:
        sched.start()
    except (KeyboardInterrupt, SystemExit):
        logger.info("Scheduler stopped by user.")

# -----------------------------
# CLI
# -----------------------------
def main():
    parser = argparse.ArgumentParser(description="RSS aggregation engine")
    parser.add_argument("--serve", action="store_true", help="Run as scheduler (periodic fetch)")
    parser.add_argument("--interval", type=int, default=SCHEDULE_INTERVAL_HOURS, help="Scheduler interval hours")
    args = parser.parse_args()

    if args.serve:
        run_scheduler(args.interval)
    else:
        run_once()

if __name__ == "__main__":
    main()

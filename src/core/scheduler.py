import asyncio
import logging
import logging.handlers
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Any
from concurrent.futures import ThreadPoolExecutor
import threading
import signal
import sys

from core.config import Config
from core.post_manager import PostManager, TrackedPost
from core.data_writer import ParquetDataWriter
from scrapers.base import BaseScraper, PostData
from scrapers.hackernews import HackerNewsScraper
from scrapers.reddit import RedditScraper
from utils.rate_limiter import MultiSiteRateLimiter, RateLimitConfig, AdaptiveRateLimiter


class ForumTracker:
    """Main coordinator for the forum tracking system."""
    
    def __init__(self, config_path: str = "config/settings.yaml"):
        self.config = Config(config_path)
        self.config.expand_paths()
        
        # Core components
        self.post_manager = PostManager(self.config.storage.database_path)
        self.data_writer = ParquetDataWriter(self.config.storage.parquet_path)
        
        # Scrapers
        self.scrapers: Dict[str, BaseScraper] = {}
        self.rate_limiters: Dict[str, AdaptiveRateLimiter] = {}
        
        # Threading
        self.discovery_executor = ThreadPoolExecutor(
            max_workers=self.config.threading.discovery_workers,
            thread_name_prefix="discovery"
        )
        self.tracking_executor = ThreadPoolExecutor(
            max_workers=self.config.threading.tracking_workers,
            thread_name_prefix="tracking"
        )
        
        # Control flags
        self.running = False
        self.shutdown_event = asyncio.Event()
        
        # Timing
        self.last_discovery = {}  # site -> datetime
        self.last_cleanup = datetime.min.replace(tzinfo=timezone.utc)
        
        # Setup logging
        self.logger = self._setup_logging()
        
        # Initialize scrapers
        self._init_scrapers()
        
        # Setup signal handlers
        self._setup_signal_handlers()
    
    def _setup_logging(self) -> logging.Logger:
        """Setup logging configuration."""
        logging.basicConfig(
            level=getattr(logging, self.config.logging.level),
            format=self.config.logging.format,
            handlers=[
                logging.StreamHandler(),
                logging.handlers.RotatingFileHandler(
                    f"{self.config.storage.log_path}/forum_tracker.log",
                    maxBytes=self.config.logging.max_file_size_mb * 1024 * 1024,
                    backupCount=self.config.logging.backup_count
                )
            ]
        )
        return logging.getLogger("forum_tracker")
    
    def _init_scrapers(self):
        """Initialize scrapers for enabled sites."""
        for site_config in self.config.get_enabled_sites():
            try:
                # Create scraper based on type
                if site_config.name == 'hackernews':
                    scraper = HackerNewsScraper(site_config.name, site_config.config)
                elif site_config.name == 'reddit':
                    scraper = RedditScraper(site_config.name, site_config.config)
                else:
                    self.logger.warning(f"Unknown site type: {site_config.name}")
                    continue
                
                self.scrapers[site_config.name] = scraper
                
                # Setup rate limiter
                rate_limit_info = scraper.get_rate_limit()
                rate_config = RateLimitConfig(
                    requests_per_minute=rate_limit_info.get('requests_per_minute', 60),
                    burst_size=min(10, rate_limit_info.get('requests_per_minute', 60) // 6),
                    crawl_delay=rate_limit_info.get('crawl_delay', 1.0)
                )
                
                self.rate_limiters[site_config.name] = AdaptiveRateLimiter(rate_config)
                
                self.logger.info(f"Initialized scraper for {site_config.name}")
                
            except Exception as e:
                self.logger.error(f"Failed to initialize scraper for {site_config.name}: {e}")
    
    def _setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown."""
        def signal_handler(signum, frame):
            self.logger.info(f"Received signal {signum}, shutting down gracefully...")
            self.running = False
            self.shutdown_event.set()
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
    
    async def start(self):
        """Start the forum tracking system."""
        self.logger.info("Starting Forum Tracker")
        self.running = True
        
        # Start main loop
        try:
            await self._main_loop()
        except Exception as e:
            self.logger.error(f"Main loop error: {e}")
        finally:
            await self._cleanup()
    
    async def stop(self):
        """Stop the forum tracking system."""
        self.logger.info("Stopping Forum Tracker")
        self.running = False
        self.shutdown_event.set()
    
    async def _main_loop(self):
        """Main execution loop."""
        while self.running and not self.shutdown_event.is_set():
            try:
                # Check what needs to be done
                tasks = []
                
                # Discovery phase
                for site_name in self.scrapers.keys():
                    if self._should_run_discovery(site_name):
                        task = asyncio.create_task(self._run_discovery(site_name))
                        tasks.append(task)
                
                # Tracking phase
                posts_to_update = self.post_manager.get_posts_due_for_update(
                    limit=self.config.threading.tracking_workers * 10
                )
                
                if posts_to_update:
                    # Group posts by site for efficient processing
                    posts_by_site = {}
                    for post in posts_to_update:
                        if post.site not in posts_by_site:
                            posts_by_site[post.site] = []
                        posts_by_site[post.site].append(post)
                    
                    # Create tracking tasks
                    for site_name, posts in posts_by_site.items():
                        if site_name in self.scrapers:
                            task = asyncio.create_task(self._run_tracking(site_name, posts))
                            tasks.append(task)
                
                # Cleanup phase
                if self._should_run_cleanup():
                    task = asyncio.create_task(self._run_cleanup())
                    tasks.append(task)
                
                # Execute all tasks
                if tasks:
                    self.logger.debug(f"Running {len(tasks)} tasks")
                    await asyncio.gather(*tasks, return_exceptions=True)
                
                # Wait before next iteration
                try:
                    await asyncio.wait_for(
                        self.shutdown_event.wait(),
                        timeout=min(
                            self.config.timing.discovery_interval,
                            self.config.timing.tracking_interval
                        ) // 10  # Check 10 times per interval
                    )
                    break  # Shutdown requested
                except asyncio.TimeoutError:
                    pass  # Continue loop
                
            except Exception as e:
                self.logger.error(f"Error in main loop: {e}")
                await asyncio.sleep(10)  # Brief pause before retrying
    
    def _should_run_discovery(self, site_name: str) -> bool:
        """Check if discovery should run for a site."""
        last_run = self.last_discovery.get(site_name, datetime.min.replace(tzinfo=timezone.utc))
        interval = timedelta(seconds=self.config.timing.discovery_interval)
        return datetime.now(timezone.utc) - last_run >= interval
    
    def _should_run_cleanup(self) -> bool:
        """Check if cleanup should run."""
        interval = timedelta(seconds=self.config.timing.cleanup_interval)
        return datetime.now(timezone.utc) - self.last_cleanup >= interval
    
    async def _run_discovery(self, site_name: str):
        """Run discovery for a specific site."""
        try:
            self.logger.info(f"Starting discovery for {site_name}")
            scraper = self.scrapers[site_name]
            rate_limiter = self.rate_limiters[site_name]
            
            # Discover new posts
            discovered_posts = await scraper.discover_posts()
            
            # Process discovered posts
            new_posts_count = 0
            initial_data_batch = []
            
            for discovered_post in discovered_posts:
                # Add to tracking database
                if self.post_manager.add_post(
                    discovered_post.post_id,
                    discovered_post.site,
                    discovered_post.url
                ):
                    new_posts_count += 1
                    initial_data_batch.append(discovered_post.initial_data)
                    rate_limiter.report_success()
            
            # Write initial data to parquet
            if initial_data_batch:
                self.data_writer.write_posts(initial_data_batch)
            
            # Update site metadata
            self.post_manager.update_site_metadata(
                site_name,
                last_discovery=datetime.now(timezone.utc),
                metadata={'posts_discovered': len(discovered_posts), 'new_posts': new_posts_count}
            )
            
            self.last_discovery[site_name] = datetime.now(timezone.utc)
            
            self.logger.info(
                f"Discovery for {site_name} complete: "
                f"{len(discovered_posts)} discovered, {new_posts_count} new"
            )
            
        except Exception as e:
            self.logger.error(f"Discovery failed for {site_name}: {e}")
            if site_name in self.rate_limiters:
                self.rate_limiters[site_name].report_server_error()
    
    async def _run_tracking(self, site_name: str, posts: List[TrackedPost]):
        """Run tracking updates for a list of posts."""
        try:
            self.logger.info(f"Starting tracking for {site_name}: {len(posts)} posts")
            scraper = self.scrapers[site_name]
            rate_limiter = self.rate_limiters[site_name]
            
            updated_data_batch = []
            
            # Process posts with concurrency control
            semaphore = asyncio.Semaphore(5)  # Limit concurrent requests
            
            async def update_post(post: TrackedPost):
                async with semaphore:
                    try:
                        await rate_limiter.acquire()
                        
                        # Fetch current data
                        current_data = await scraper.fetch_post_data(post.post_id)
                        
                        if current_data:
                            # Get previous data for activity calculation
                            previous_data_df = self.data_writer.get_latest_data_for_posts(
                                [post.post_id], site_name
                            )
                            
                            previous_data = None
                            if not previous_data_df.empty:
                                # Convert DataFrame row back to PostData (simplified)
                                row = previous_data_df.iloc[0]
                                previous_data = PostData(
                                    post_id=row['post_id'],
                                    site=row['site'],
                                    title=row['title'],
                                    url=row['url'],
                                    author=row['author'],
                                    created_at=row['created_at'],
                                    score=row['score'],
                                    comment_count=row['comment_count'],
                                    timestamp=row['timestamp']
                                )
                            
                            # Calculate activity and next update time
                            if hasattr(scraper, 'calculate_activity_score'):
                                activity_score = scraper.calculate_activity_score(current_data, previous_data)
                            else:
                                activity_score = 1.0  # Default
                            
                            age_days = (datetime.now(timezone.utc) - post.discovered_at).days
                            
                            # Check if we should continue tracking
                            should_continue = scraper.should_continue_tracking(current_data, age_days)
                            
                            if should_continue:
                                if hasattr(scraper, 'get_next_update_time'):
                                    next_update = scraper.get_next_update_time(current_data, activity_score, age_days)
                                else:
                                    next_update = datetime.now(timezone.utc) + timedelta(minutes=5)
                                
                                # Update post in database with score tracking
                                self.post_manager.update_post_with_score_tracking(
                                    post.post_id,
                                    post.site,
                                    current_data.score,
                                    activity_score,
                                    next_update
                                )
                                
                                updated_data_batch.append(current_data)
                                rate_limiter.report_success()
                            else:
                                # Retire the post
                                self.post_manager.retire_post(post.post_id, post.site)
                                self.logger.debug(f"Retired post {post.site}:{post.post_id} (age: {age_days} days)")
                        else:
                            # Failed to fetch data, might be deleted
                            self.logger.warning(f"Failed to fetch data for {post.site}:{post.post_id}")
                            rate_limiter.report_server_error()
                    
                    except Exception as e:
                        self.logger.error(f"Failed to update post {post.site}:{post.post_id}: {e}")
                        rate_limiter.report_server_error()
            
            # Execute updates
            await asyncio.gather(*[update_post(post) for post in posts], return_exceptions=True)
            
            # Write updated data to parquet
            if updated_data_batch:
                self.data_writer.write_posts(updated_data_batch)
            
            self.logger.info(f"Tracking for {site_name} complete: {len(updated_data_batch)} posts updated")
            
        except Exception as e:
            self.logger.error(f"Tracking failed for {site_name}: {e}")
    
    async def _run_cleanup(self):
        """Run cleanup operations."""
        try:
            self.logger.info("Starting cleanup")
            
            # Get posts that should be retired due to inactivity (24 hours no upvotes)
            inactive_posts = self.post_manager.get_posts_for_inactivity_retirement(24)
            
            # Get posts that should be retired due to age/low activity (legacy cleanup)
            old_posts = self.post_manager.get_posts_for_cleanup(
                self.config.lifecycle.max_tracking_age_days,
                self.config.lifecycle.min_activity_threshold
            )
            
            # Combine both lists and remove duplicates
            all_posts_to_retire = {post.post_id: post for post in inactive_posts}
            for post in old_posts:
                all_posts_to_retire[post.post_id] = post
            
            # Retire posts
            retired_count = 0
            inactivity_retired = 0
            for post in all_posts_to_retire.values():
                if self.post_manager.retire_post(post.post_id, post.site):
                    retired_count += 1
                    if post in inactive_posts:
                        inactivity_retired += 1
            
            # Compact parquet files
            await asyncio.get_event_loop().run_in_executor(
                None, self.data_writer.compact_partitions
            )
            
            self.last_cleanup = datetime.now(timezone.utc)
            
            self.logger.info(f"Cleanup complete: {retired_count} posts retired ({inactivity_retired} due to inactivity)")
            
        except Exception as e:
            self.logger.error(f"Cleanup failed: {e}")
    
    async def _cleanup(self):
        """Cleanup resources."""
        self.logger.info("Cleaning up resources")
        
        # Cleanup scrapers
        for scraper in self.scrapers.values():
            try:
                if hasattr(scraper, 'cleanup_session'):
                    await scraper.cleanup_session()
            except Exception as e:
                self.logger.error(f"Error cleaning up scraper: {e}")
        
        # Shutdown executors
        self.discovery_executor.shutdown(wait=True)
        self.tracking_executor.shutdown(wait=True)
    
    def get_status(self) -> Dict[str, Any]:
        """Get system status."""
        stats = self.post_manager.get_stats()
        storage_stats = self.data_writer.get_storage_stats()
        
        rate_limiter_stats = {}
        for site_name, limiter in self.rate_limiters.items():
            rate_limiter_stats[site_name] = limiter.get_status()
        
        return {
            'running': self.running,
            'post_stats': stats,
            'storage_stats': storage_stats,
            'rate_limiters': rate_limiter_stats,
            'last_discovery': {
                site: last_time.isoformat() if last_time != datetime.min.replace(tzinfo=timezone.utc) else None
                for site, last_time in self.last_discovery.items()
            },
            'last_cleanup': self.last_cleanup.isoformat() if self.last_cleanup != datetime.min.replace(tzinfo=timezone.utc) else None,
            'scrapers': {
                name: scraper.get_scraper_stats() if hasattr(scraper, 'get_scraper_stats') else {}
                for name, scraper in self.scrapers.items()
            }
        }


# Main entry point for running the tracker
async def main():
    """Main entry point."""
    tracker = ForumTracker()
    try:
        await tracker.start()
    except KeyboardInterrupt:
        await tracker.stop()
    except Exception as e:
        logging.error(f"Tracker error: {e}")
        await tracker.stop()


if __name__ == "__main__":
    asyncio.run(main())
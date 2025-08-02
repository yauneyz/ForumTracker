import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Any, Optional
import json

from scrapers.base import HTTPScraper, PostData, DiscoveredPost
from utils.rate_limiter import RateLimitConfig


class HackerNewsScraper(HTTPScraper):
    """Scraper for Hacker News using their Firebase API."""
    
    def __init__(self, site_name: str, config: Dict[str, Any]):
        super().__init__(site_name, config)
        
        # API endpoints
        self.endpoints = config.get('endpoints', {})
        self.front_page_url = self.endpoints.get('front_page')
        self.new_posts_url = self.endpoints.get('new_posts')
        self.item_detail_url = self.endpoints.get('item_detail')
        
        # Discovery settings
        self.discovery_config = config.get('discovery', {})
        self.max_posts_per_run = self.discovery_config.get('max_posts_per_run', 50)
        self.min_score_threshold = self.discovery_config.get('min_score_threshold', 1)
        self.max_age_hours = self.discovery_config.get('max_age_hours', 24)
        
        # Tracking settings
        self.tracking_config = config.get('tracking', {})
        self.fields_to_track = self.tracking_config.get('fields_to_track', [
            'score', 'descendants', 'title', 'url', 'by', 'time'
        ])
        
        self.logger = logging.getLogger("scraper.hackernews")
    
    async def discover_posts(self) -> List[DiscoveredPost]:
        """
        Discover new posts from Hacker News front page and new posts.
        
        Returns:
            List of discovered posts
        """
        discovered_posts = []
        
        try:
            # Get post IDs only from new posts to track complete lifecycle
            new_post_ids = await self._get_post_ids(self.new_posts_url)
            
            # Use new posts only (no need to combine/deduplicate)
            all_post_ids = new_post_ids
            
            # Limit the number of posts to process
            if len(all_post_ids) > self.max_posts_per_run:
                all_post_ids = all_post_ids[:self.max_posts_per_run]
            
            self.logger.info(f"Processing {len(all_post_ids)} posts for discovery")
            
            # Fetch details for each post
            tasks = []
            for post_id in all_post_ids:
                tasks.append(self._fetch_post_details(str(post_id)))
            
            # Execute requests with concurrency limit
            semaphore = asyncio.Semaphore(5)  # Limit to 5 concurrent requests
            post_details = await asyncio.gather(*[
                self._semaphore_fetch(semaphore, task) for task in tasks
            ], return_exceptions=True)
            
            # Process results and filter
            for post_id, details in zip(all_post_ids, post_details):
                if isinstance(details, Exception):
                    self.logger.warning(f"Failed to fetch details for post {post_id}: {details}")
                    continue
                
                if details and self._should_track_post(details):
                    try:
                        post_data = self._parse_post_data(details)
                        discovered_post = DiscoveredPost(
                            post_id=str(post_id),
                            site=self.site_name,
                            url=details.get('url'),
                            initial_data=post_data
                        )
                        discovered_posts.append(discovered_post)
                    except Exception as e:
                        self.logger.warning(f"Failed to parse post {post_id}: {e}")
            
            self.logger.info(f"Discovered {len(discovered_posts)} new posts")
            return discovered_posts
            
        except Exception as e:
            self.logger.error(f"Failed to discover posts: {e}")
            return []
    
    async def _semaphore_fetch(self, semaphore: asyncio.Semaphore, task):
        """Execute task with semaphore limit."""
        async with semaphore:
            return await task
    
    async def _get_post_ids(self, url: str) -> List[int]:
        """
        Get list of post IDs from a Hacker News endpoint.
        
        Args:
            url: API endpoint URL
            
        Returns:
            List of post IDs
        """
        try:
            data = await self.make_request(url)
            if data and isinstance(data, list):
                return data
            return []
        except Exception as e:
            self.logger.error(f"Failed to get post IDs from {url}: {e}")
            return []
    
    async def _fetch_post_details(self, post_id: str) -> Optional[Dict[str, Any]]:
        """
        Fetch detailed information for a specific post.
        
        Args:
            post_id: Hacker News post ID
            
        Returns:
            Post details dictionary or None
        """
        url = self.item_detail_url.format(item_id=post_id)
        return await self.make_request(url)
    
    def _should_track_post(self, post_details: Dict[str, Any]) -> bool:
        """
        Determine if a post should be tracked based on our criteria.
        
        Args:
            post_details: Post details from API
            
        Returns:
            True if post should be tracked
        """
        # Must be a story (not comment, etc.)
        if post_details.get('type') != 'story':
            return False
        
        # Must not be deleted
        if post_details.get('deleted', False):
            return False
        
        # Allow 0-score posts since we're tracking from /new
        # Only filter out posts with negative scores (shouldn't happen but just in case)
        score = post_details.get('score', 0)
        if score < 0:
            return False
        
        # Check age
        post_time = post_details.get('time')
        if post_time:
            post_datetime = datetime.fromtimestamp(post_time, tz=timezone.utc)
            age_hours = (datetime.now(timezone.utc) - post_datetime).total_seconds() / 3600
            if age_hours > self.max_age_hours:
                return False
        
        return True
    
    async def fetch_post_data(self, post_id: str) -> Optional[PostData]:
        """
        Fetch current data for a specific post.
        
        Args:
            post_id: Hacker News post ID
            
        Returns:
            Current post data or None if not found
        """
        try:
            details = await self._fetch_post_details(post_id)
            if details:
                return self._parse_post_data(details)
            return None
        except Exception as e:
            self.logger.error(f"Failed to fetch post data for {post_id}: {e}")
            return None
    
    def _parse_post_data(self, details: Dict[str, Any]) -> PostData:
        """
        Parse post details into PostData object.
        
        Args:
            details: Post details from API
            
        Returns:
            PostData object
        """
        # Extract timestamp
        post_time = details.get('time')
        created_at = datetime.fromtimestamp(post_time, tz=timezone.utc) if post_time else datetime.now(timezone.utc)
        
        # Handle missing fields gracefully
        post_data = PostData(
            post_id=str(details.get('id', '')),
            site=self.site_name,
            title=details.get('title', ''),
            url=details.get('url'),  # Can be None for Ask HN posts
            author=details.get('by', ''),
            created_at=created_at,
            score=details.get('score', 0),
            comment_count=details.get('descendants', 0),
            timestamp=datetime.now(timezone.utc),
            raw_data=details
        )
        
        return post_data
    
    def get_rate_limit(self) -> Dict[str, int]:
        """
        Get rate limiting parameters for Hacker News.
        
        Returns:
            Dictionary with rate limiting info
        """
        rate_limit_config = self.config.get('rate_limit', {})
        return {
            'requests_per_minute': rate_limit_config.get('requests_per_minute', 60),
            'crawl_delay': rate_limit_config.get('crawl_delay', 1)
        }
    
    def should_continue_tracking(self, post_data: PostData, age_days: int) -> bool:
        """
        Determine if a post should continue being tracked.
        
        Args:
            post_data: Latest post data
            age_days: Age of post in days
            
        Returns:
            True if tracking should continue
        """
        # Stop tracking very old posts
        if age_days > 30:
            return False
        
        # Stop tracking posts with very low engagement
        if age_days > 7 and post_data.score < 10 and post_data.comment_count < 5:
            return False
        
        # Stop tracking posts that have been dead for a while
        if age_days > 3 and post_data.score < 5:
            return False
        
        return True
    
    def calculate_activity_score(self, current_data: PostData, previous_data: Optional[PostData]) -> float:
        """
        Calculate activity score based on recent changes.
        
        Args:
            current_data: Current post data
            previous_data: Previous post data (can be None)
            
        Returns:
            Activity score (higher = more active)
        """
        if not previous_data:
            # New post, score based on current metrics
            return min(10.0, (current_data.score + current_data.comment_count) / 10.0)
        
        # Calculate changes
        score_delta = current_data.score - previous_data.score
        comment_delta = current_data.comment_count - previous_data.comment_count
        time_delta_hours = (current_data.timestamp - previous_data.timestamp).total_seconds() / 3600
        
        if time_delta_hours <= 0:
            return 0.0
        
        # Calculate velocity (changes per hour)
        score_velocity = score_delta / time_delta_hours
        comment_velocity = comment_delta / time_delta_hours
        
        # Combine velocities with weights
        activity_score = (score_velocity * 1.0) + (comment_velocity * 2.0)
        
        # Cap the score
        return max(0.0, min(10.0, activity_score))
    
    def get_next_update_time(self, post_data: PostData, activity_score: float, age_days: int) -> datetime:
        """
        Calculate when to next update this post based on activity and age.
        
        Args:
            post_data: Current post data
            activity_score: Current activity score
            age_days: Age of post in days
            
        Returns:
            Next update time
        """
        base_interval_minutes = self.tracking_config.get('update_frequency_minutes', 5)
        
        # Calculate post age in hours
        now = datetime.now(timezone.utc)
        age_hours = (now - post_data.created_at).total_seconds() / 3600
        
        # FIRST 2 HOURS: Always check every 5 minutes (critical momentum period)
        if age_hours < 2.0:
            interval_minutes = base_interval_minutes
        else:
            # After 2 hours: Use activity-based intervals
            if activity_score > 5.0:
                interval_minutes = base_interval_minutes  # High activity: frequent updates
            elif activity_score > 2.0:
                interval_minutes = base_interval_minutes * 2  # Medium activity
            elif activity_score > 0.5:
                interval_minutes = base_interval_minutes * 4  # Low activity
            else:
                interval_minutes = base_interval_minutes * 8  # Very low activity
            
            # Adjust interval based on age (only after 2 hours)
            if age_days > 7:
                interval_minutes *= 2  # Older posts update less frequently
            elif age_days > 14:
                interval_minutes *= 4
        
        # Cap the interval
        interval_minutes = min(interval_minutes, 1440)  # Max 24 hours
        
        return datetime.now(timezone.utc) + timedelta(minutes=interval_minutes)
    
    async def get_post_comments(self, post_id: str) -> List[Dict[str, Any]]:
        """
        Get comments for a post (for future enhancement).
        
        Args:
            post_id: Post ID
            
        Returns:
            List of comment data
        """
        # This could be implemented to fetch comment trees
        # For now, we just track comment count from the main post data
        return []
    
    def get_scraper_stats(self) -> Dict[str, Any]:
        """
        Get scraper-specific statistics.
        
        Returns:
            Dictionary with scraper stats
        """
        return {
            'site': self.site_name,
            'endpoints': self.endpoints,
            'max_posts_per_run': self.max_posts_per_run,
            'min_score_threshold': self.min_score_threshold,
            'max_age_hours': self.max_age_hours,
            'fields_tracked': self.fields_to_track
        }
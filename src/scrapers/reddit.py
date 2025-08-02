import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Any, Optional
import json
import os
import base64

from scrapers.base import APIScraper, PostData, DiscoveredPost


class RedditScraper(APIScraper):
    """Scraper for Reddit using their official API."""
    
    def __init__(self, site_name: str, config: Dict[str, Any]):
        super().__init__(site_name, config)
        
        # API configuration
        self.api_config = config.get('api', {})
        self.client_id = self._get_env_var(self.api_config.get('client_id', ''))
        self.client_secret = self._get_env_var(self.api_config.get('client_secret', ''))
        
        # OAuth configuration
        self.oauth_config = config.get('oauth', {})
        self.oauth_endpoint = self.oauth_config.get('endpoint')
        
        # Discovery settings
        self.discovery_config = config.get('discovery', {})
        self.subreddits = self.discovery_config.get('subreddits', ['programming'])
        self.sort_methods = self.discovery_config.get('sort_methods', ['hot', 'new'])
        self.max_posts_per_subreddit = self.discovery_config.get('max_posts_per_subreddit', 25)
        self.min_score_threshold = self.discovery_config.get('min_score_threshold', 10)
        
        # Tracking settings
        self.tracking_config = config.get('tracking', {})
        self.fields_to_track = self.tracking_config.get('fields_to_track', [
            'score', 'num_comments', 'title', 'url', 'author', 'created_utc', 'upvote_ratio'
        ])
        
        self.base_api_url = "https://oauth.reddit.com"
        self.logger = logging.getLogger("scraper.reddit")
    
    def _get_env_var(self, var_name: str) -> str:
        """
        Get environment variable, handling ${VAR_NAME} format.
        
        Args:
            var_name: Variable name, possibly in ${VAR_NAME} format
            
        Returns:
            Environment variable value
        """
        if var_name.startswith('${') and var_name.endswith('}'):
            env_var = var_name[2:-1]
            return os.getenv(env_var, '')
        return var_name
    
    async def authenticate(self) -> bool:
        """
        Authenticate with Reddit API using client credentials flow.
        
        Returns:
            True if authentication successful
        """
        if not self.client_id or not self.client_secret:
            self.logger.error("Reddit API credentials not configured")
            return False
        
        try:
            # Prepare authentication
            auth_string = f"{self.client_id}:{self.client_secret}"
            auth_bytes = auth_string.encode('ascii')
            auth_b64 = base64.b64encode(auth_bytes).decode('ascii')
            
            headers = {
                'Authorization': f'Basic {auth_b64}',
                'User-Agent': self.api_config.get('user_agent', 'ForumTracker/1.0')
            }
            
            data = {
                'grant_type': 'client_credentials'
            }
            
            # Setup session for auth request
            import aiohttp
            async with aiohttp.ClientSession() as session:
                async with session.post(self.oauth_endpoint, headers=headers, data=data) as response:
                    if response.status == 200:
                        auth_data = await response.json()
                        self.auth_token = auth_data.get('access_token')
                        
                        if self.auth_token:
                            self.logger.info("Successfully authenticated with Reddit API")
                            return True
                        else:
                            self.logger.error("No access token in Reddit auth response")
                            return False
                    else:
                        error_text = await response.text()
                        self.logger.error(f"Reddit authentication failed: {response.status} - {error_text}")
                        return False
        
        except Exception as e:
            self.logger.error(f"Failed to authenticate with Reddit: {e}")
            return False
    
    async def discover_posts(self) -> List[DiscoveredPost]:
        """
        Discover new posts from configured subreddits.
        
        Returns:
            List of discovered posts
        """
        discovered_posts = []
        
        try:
            for subreddit in self.subreddits:
                for sort_method in self.sort_methods:
                    posts = await self._get_subreddit_posts(subreddit, sort_method)
                    
                    for post in posts:
                        if self._should_track_post(post):
                            try:
                                post_data = self._parse_post_data(post)
                                discovered_post = DiscoveredPost(
                                    post_id=post['id'],
                                    site=self.site_name,
                                    url=post.get('url'),
                                    initial_data=post_data
                                )
                                discovered_posts.append(discovered_post)
                            except Exception as e:
                                self.logger.warning(f"Failed to parse Reddit post {post.get('id')}: {e}")
            
            # Remove duplicates based on post_id
            unique_posts = {}
            for post in discovered_posts:
                unique_posts[post.post_id] = post
            
            discovered_posts = list(unique_posts.values())
            self.logger.info(f"Discovered {len(discovered_posts)} unique Reddit posts")
            return discovered_posts
            
        except Exception as e:
            self.logger.error(f"Failed to discover Reddit posts: {e}")
            return []
    
    async def _get_subreddit_posts(self, subreddit: str, sort_method: str) -> List[Dict[str, Any]]:
        """
        Get posts from a specific subreddit with given sort method.
        
        Args:
            subreddit: Subreddit name
            sort_method: Sort method ('hot', 'new', 'top', etc.)
            
        Returns:
            List of post data dictionaries
        """
        try:
            url = f"{self.base_api_url}/r/{subreddit}/{sort_method}.json"
            params = {
                'limit': self.max_posts_per_subreddit,
                't': 'day' if sort_method == 'top' else None  # For top posts, limit to today
            }
            
            # Remove None values
            params = {k: v for k, v in params.items() if v is not None}
            
            data = await self.make_api_request(url, params=params)
            
            if data and 'data' in data and 'children' in data['data']:
                posts = []
                for child in data['data']['children']:
                    if child.get('kind') == 't3':  # t3 = link/post
                        posts.append(child['data'])
                return posts
            
            return []
            
        except Exception as e:
            self.logger.error(f"Failed to get posts from r/{subreddit} ({sort_method}): {e}")
            return []
    
    def _should_track_post(self, post_data: Dict[str, Any]) -> bool:
        """
        Determine if a post should be tracked.
        
        Args:
            post_data: Post data from Reddit API
            
        Returns:
            True if post should be tracked
        """
        # Must not be deleted or removed
        if post_data.get('removed_by_category') or post_data.get('banned_by'):
            return False
        
        # Check score threshold
        score = post_data.get('score', 0)
        if score < self.min_score_threshold:
            return False
        
        # Check if it's a self-post vs link (you might want to track both)
        # For now, we track both
        
        # Check age (Reddit uses UTC timestamps)
        created_utc = post_data.get('created_utc')
        if created_utc:
            post_datetime = datetime.fromtimestamp(created_utc, tz=timezone.utc)
            age_hours = (datetime.now(timezone.utc) - post_datetime).total_seconds() / 3600
            # Track posts up to 48 hours old for discovery
            if age_hours > 48:
                return False
        
        return True
    
    async def fetch_post_data(self, post_id: str) -> Optional[PostData]:
        """
        Fetch current data for a specific Reddit post.
        
        Args:
            post_id: Reddit post ID
            
        Returns:
            Current post data or None if not found
        """
        try:
            # Reddit API requires the full post name format
            url = f"{self.base_api_url}/comments/{post_id}.json"
            
            data = await self.make_api_request(url)
            
            if data and isinstance(data, list) and len(data) > 0:
                # Reddit returns a list, first item is the post data
                post_listing = data[0]
                if 'data' in post_listing and 'children' in post_listing['data']:
                    children = post_listing['data']['children']
                    if children and children[0].get('kind') == 't3':
                        post_data = children[0]['data']
                        return self._parse_post_data(post_data)
            
            return None
            
        except Exception as e:
            self.logger.error(f"Failed to fetch Reddit post data for {post_id}: {e}")
            return None
    
    def _parse_post_data(self, post_data: Dict[str, Any]) -> PostData:
        """
        Parse Reddit post data into PostData object.
        
        Args:
            post_data: Post data from Reddit API
            
        Returns:
            PostData object
        """
        # Handle timestamp
        created_utc = post_data.get('created_utc')
        created_at = datetime.fromtimestamp(created_utc, tz=timezone.utc) if created_utc else datetime.now(timezone.utc)
        
        # Handle URL - Reddit posts can be self-posts without external URLs
        url = post_data.get('url')
        if url and url.startswith('/r/'):
            # Convert relative URLs to absolute
            url = f"https://www.reddit.com{url}"
        
        return PostData(
            post_id=post_data.get('id', ''),
            site=self.site_name,
            title=post_data.get('title', ''),
            url=url,
            author=post_data.get('author', ''),
            created_at=created_at,
            score=post_data.get('score', 0),
            comment_count=post_data.get('num_comments', 0),
            timestamp=datetime.now(timezone.utc),
            raw_data=post_data
        )
    
    def get_rate_limit(self) -> Dict[str, int]:
        """
        Get rate limiting parameters for Reddit.
        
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
        Determine if a Reddit post should continue being tracked.
        
        Args:
            post_data: Latest post data
            age_days: Age of post in days
            
        Returns:
            True if tracking should continue
        """
        # Stop tracking very old posts
        if age_days > 14:  # Reddit posts tend to have shorter lifespans than HN
            return False
        
        # Stop tracking posts with very low engagement
        if age_days > 3 and post_data.score < 50 and post_data.comment_count < 10:
            return False
        
        # Stop tracking posts that are barely active
        if age_days > 1 and post_data.score < 20:
            return False
        
        return True
    
    def calculate_activity_score(self, current_data: PostData, previous_data: Optional[PostData]) -> float:
        """
        Calculate activity score for Reddit posts.
        
        Args:
            current_data: Current post data
            previous_data: Previous post data (can be None)
            
        Returns:
            Activity score
        """
        if not previous_data:
            # New post, score based on current metrics
            # Reddit posts can get higher scores than HN
            return min(10.0, (current_data.score + current_data.comment_count) / 50.0)
        
        # Calculate changes
        score_delta = current_data.score - previous_data.score
        comment_delta = current_data.comment_count - previous_data.comment_count
        time_delta_hours = (current_data.timestamp - previous_data.timestamp).total_seconds() / 3600
        
        if time_delta_hours <= 0:
            return 0.0
        
        # Calculate velocity
        score_velocity = score_delta / time_delta_hours
        comment_velocity = comment_delta / time_delta_hours
        
        # Reddit-specific weights (comments are very important)
        activity_score = (score_velocity * 0.5) + (comment_velocity * 3.0)
        
        return max(0.0, min(10.0, activity_score))
    
    def get_next_update_time(self, post_data: PostData, activity_score: float, age_days: int) -> datetime:
        """
        Calculate when to next update this Reddit post.
        
        Args:
            post_data: Current post data
            activity_score: Current activity score
            age_days: Age of post in days
            
        Returns:
            Next update time
        """
        base_interval_minutes = self.tracking_config.get('update_frequency_minutes', 10)
        
        # Reddit posts can be very active, so check more frequently when active
        if activity_score > 7.0:
            interval_minutes = base_interval_minutes // 2  # Very high activity
        elif activity_score > 3.0:
            interval_minutes = base_interval_minutes  # High activity
        elif activity_score > 1.0:
            interval_minutes = base_interval_minutes * 2  # Medium activity
        else:
            interval_minutes = base_interval_minutes * 4  # Low activity
        
        # Age-based adjustments
        if age_days > 7:
            interval_minutes *= 3  # Much older posts
        elif age_days > 3:
            interval_minutes *= 2  # Older posts
        
        # Cap the interval
        interval_minutes = min(interval_minutes, 720)  # Max 12 hours
        
        return datetime.now(timezone.utc) + timedelta(minutes=interval_minutes)
    
    async def get_post_subreddit(self, post_id: str) -> Optional[str]:
        """
        Get the subreddit for a specific post.
        
        Args:
            post_id: Reddit post ID
            
        Returns:
            Subreddit name or None
        """
        try:
            post_data = await self.fetch_post_data(post_id)
            if post_data and post_data.raw_data:
                return post_data.raw_data.get('subreddit')
            return None
        except Exception as e:
            self.logger.error(f"Failed to get subreddit for post {post_id}: {e}")
            return None
    
    def get_scraper_stats(self) -> Dict[str, Any]:
        """
        Get Reddit scraper statistics.
        
        Returns:
            Dictionary with scraper stats
        """
        return {
            'site': self.site_name,
            'subreddits': self.subreddits,
            'sort_methods': self.sort_methods,
            'max_posts_per_subreddit': self.max_posts_per_subreddit,
            'min_score_threshold': self.min_score_threshold,
            'fields_tracked': self.fields_to_track,
            'authenticated': self.auth_token is not None
        }
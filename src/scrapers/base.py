from abc import ABC, abstractmethod
from typing import List, Dict, Any, Optional
from dataclasses import dataclass
from datetime import datetime
import logging


@dataclass
class PostData:
    post_id: str
    site: str
    title: str
    url: Optional[str]
    author: str
    created_at: datetime
    score: int
    comment_count: int
    timestamp: datetime
    raw_data: Dict[str, Any] = None


@dataclass
class DiscoveredPost:
    post_id: str
    site: str
    url: Optional[str]
    initial_data: PostData


class BaseScraper(ABC):
    def __init__(self, site_name: str, config: Dict[str, Any]):
        self.site_name = site_name
        self.config = config
        self.logger = logging.getLogger(f"scraper.{site_name}")
    
    @abstractmethod
    async def discover_posts(self) -> List[DiscoveredPost]:
        """
        Discover new posts to start tracking.
        
        Returns:
            List of discovered posts with initial data
        """
        pass
    
    @abstractmethod
    async def fetch_post_data(self, post_id: str) -> Optional[PostData]:
        """
        Fetch current data for a specific post.
        
        Args:
            post_id: Unique identifier for the post
            
        Returns:
            Current post data or None if post not found/accessible
        """
        pass
    
    @abstractmethod
    def get_rate_limit(self) -> Dict[str, int]:
        """
        Get rate limiting parameters for this site.
        
        Returns:
            Dictionary with 'requests_per_minute' and 'crawl_delay'
        """
        pass
    
    @abstractmethod
    def should_continue_tracking(self, post_data: PostData, age_days: int) -> bool:
        """
        Determine if a post should continue being tracked.
        
        Args:
            post_data: Latest post data
            age_days: Age of post in days since discovery
            
        Returns:
            True if tracking should continue, False otherwise
        """
        pass
    
    def validate_post_data(self, data: PostData) -> bool:
        """
        Validate that post data contains required fields.
        
        Args:
            data: Post data to validate
            
        Returns:
            True if valid, False otherwise
        """
        required_fields = ['post_id', 'site', 'title', 'author', 'created_at', 'score', 'comment_count']
        for field in required_fields:
            if not hasattr(data, field) or getattr(data, field) is None:
                self.logger.warning(f"Missing required field '{field}' in post data")
                return False
        return True


class HTTPScraper(BaseScraper):
    """Base class for scrapers that use HTTP requests to scrape data."""
    
    def __init__(self, site_name: str, config: Dict[str, Any]):
        super().__init__(site_name, config)
        self.session = None
    
    async def setup_session(self):
        """Setup HTTP session with appropriate headers and settings."""
        import aiohttp
        headers = {
            'User-Agent': self.config.get('rate_limit', {}).get('user_agent', 'ForumTracker/1.0')
        }
        self.session = aiohttp.ClientSession(headers=headers)
    
    async def cleanup_session(self):
        """Cleanup HTTP session."""
        if self.session:
            await self.session.close()
    
    async def make_request(self, url: str, **kwargs) -> Optional[Dict[str, Any]]:
        """
        Make an HTTP request with error handling.
        
        Args:
            url: URL to request
            **kwargs: Additional arguments for the request
            
        Returns:
            JSON response data or None if failed
        """
        if not self.session:
            await self.setup_session()
        
        try:
            async with self.session.get(url, **kwargs) as response:
                response.raise_for_status()
                return await response.json()
        except Exception as e:
            self.logger.error(f"Failed to fetch {url}: {e}")
            return None


class APIScraper(BaseScraper):
    """Base class for scrapers that use official APIs."""
    
    def __init__(self, site_name: str, config: Dict[str, Any]):
        super().__init__(site_name, config)
        self.auth_token = None
        self.session = None
    
    @abstractmethod
    async def authenticate(self) -> bool:
        """
        Authenticate with the API.
        
        Returns:
            True if authentication successful, False otherwise
        """
        pass
    
    async def setup_session(self):
        """Setup HTTP session with authentication."""
        import aiohttp
        headers = {
            'User-Agent': self.config.get('api', {}).get('user_agent', 'ForumTracker/1.0')
        }
        if self.auth_token:
            headers['Authorization'] = f'Bearer {self.auth_token}'
        
        self.session = aiohttp.ClientSession(headers=headers)
    
    async def cleanup_session(self):
        """Cleanup HTTP session."""
        if self.session:
            await self.session.close()
    
    async def make_api_request(self, endpoint: str, **kwargs) -> Optional[Dict[str, Any]]:
        """
        Make an authenticated API request.
        
        Args:
            endpoint: API endpoint to call
            **kwargs: Additional arguments for the request
            
        Returns:
            JSON response data or None if failed
        """
        if not self.session:
            if not await self.authenticate():
                return None
            await self.setup_session()
        
        try:
            async with self.session.get(endpoint, **kwargs) as response:
                response.raise_for_status()
                return await response.json()
        except Exception as e:
            self.logger.error(f"Failed to fetch {endpoint}: {e}")
            return None
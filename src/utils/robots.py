import asyncio
import aiohttp
import logging
from urllib.robotparser import RobotFileParser
from urllib.parse import urljoin, urlparse
from typing import Dict, Optional, Tuple
from dataclasses import dataclass
import time


@dataclass
class RobotsInfo:
    crawl_delay: Optional[float]
    request_rate: Optional[str]  # e.g., "1/10s" for 1 request per 10 seconds
    can_fetch: bool
    last_checked: float
    user_agent: str


class RobotsChecker:
    """Manages robots.txt checking and compliance for multiple sites."""
    
    def __init__(self, user_agent: str = "ForumTracker/1.0"):
        self.user_agent = user_agent
        self.robots_cache: Dict[str, RobotsInfo] = {}
        self.cache_ttl = 3600  # Cache for 1 hour
        self.logger = logging.getLogger("robots_checker")
        self.session: Optional[aiohttp.ClientSession] = None
    
    async def setup_session(self):
        """Setup HTTP session for fetching robots.txt files."""
        if not self.session:
            headers = {'User-Agent': self.user_agent}
            self.session = aiohttp.ClientSession(headers=headers)
    
    async def cleanup_session(self):
        """Cleanup HTTP session."""
        if self.session:
            await self.session.close()
            self.session = None
    
    async def check_robots_txt(self, url: str) -> RobotsInfo:
        """
        Check robots.txt for a given URL and return crawling information.
        
        Args:
            url: The URL to check (will extract domain)
            
        Returns:
            RobotsInfo with crawling rules
        """
        domain = self._extract_domain(url)
        
        # Check cache first
        if domain in self.robots_cache:
            cached_info = self.robots_cache[domain]
            if time.time() - cached_info.last_checked < self.cache_ttl:
                return cached_info
        
        # Fetch and parse robots.txt
        robots_info = await self._fetch_and_parse_robots(domain)
        
        # Cache the result
        self.robots_cache[domain] = robots_info
        
        return robots_info
    
    def _extract_domain(self, url: str) -> str:
        """Extract domain from URL."""
        parsed = urlparse(url)
        return f"{parsed.scheme}://{parsed.netloc}"
    
    async def _fetch_and_parse_robots(self, domain: str) -> RobotsInfo:
        """
        Fetch and parse robots.txt for a domain.
        
        Args:
            domain: Domain to fetch robots.txt from
            
        Returns:
            RobotsInfo with parsed rules
        """
        robots_url = urljoin(domain, "/robots.txt")
        
        try:
            await self.setup_session()
            
            async with self.session.get(robots_url, timeout=10) as response:
                if response.status == 200:
                    robots_txt = await response.text()
                    return self._parse_robots_txt(robots_txt, domain)
                else:
                    self.logger.info(f"No robots.txt found for {domain} (status: {response.status})")
                    return self._default_robots_info(domain)
                    
        except Exception as e:
            self.logger.warning(f"Failed to fetch robots.txt for {domain}: {e}")
            return self._default_robots_info(domain)
    
    def _parse_robots_txt(self, robots_txt: str, domain: str) -> RobotsInfo:
        """
        Parse robots.txt content and extract relevant information.
        
        Args:
            robots_txt: Content of robots.txt file
            domain: Domain the robots.txt belongs to
            
        Returns:
            RobotsInfo with parsed rules
        """
        try:
            # Use urllib's RobotFileParser for basic parsing
            rp = RobotFileParser()
            rp.set_url(urljoin(domain, "/robots.txt"))
            rp.read_string(robots_txt)
            
            # Check if we can fetch the site
            can_fetch = rp.can_fetch(self.user_agent, domain)
            
            # Parse additional directives
            crawl_delay = None
            request_rate = None
            
            # Parse custom directives by looking at raw text
            lines = robots_txt.lower().split('\n')
            current_user_agent = None
            
            for line in lines:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                
                if line.startswith('user-agent:'):
                    current_user_agent = line.split(':', 1)[1].strip()
                elif self._applies_to_user_agent(current_user_agent):
                    if line.startswith('crawl-delay:'):
                        try:
                            crawl_delay = float(line.split(':', 1)[1].strip())
                        except ValueError:
                            pass
                    elif line.startswith('request-rate:'):
                        request_rate = line.split(':', 1)[1].strip()
            
            return RobotsInfo(
                crawl_delay=crawl_delay,
                request_rate=request_rate,
                can_fetch=can_fetch,
                last_checked=time.time(),
                user_agent=self.user_agent
            )
            
        except Exception as e:
            self.logger.error(f"Failed to parse robots.txt for {domain}: {e}")
            return self._default_robots_info(domain)
    
    def _applies_to_user_agent(self, robots_user_agent: Optional[str]) -> bool:
        """
        Check if a robots.txt user-agent directive applies to our user agent.
        
        Args:
            robots_user_agent: User-agent string from robots.txt
            
        Returns:
            True if the directive applies to our user agent
        """
        if not robots_user_agent:
            return False
        
        robots_user_agent = robots_user_agent.lower()
        our_user_agent = self.user_agent.lower()
        
        # Check for exact match, wildcard, or partial match
        if robots_user_agent == '*':
            return True
        elif robots_user_agent == our_user_agent:
            return True
        elif robots_user_agent in our_user_agent:
            return True
        
        return False
    
    def _default_robots_info(self, domain: str) -> RobotsInfo:
        """
        Return default robots info when robots.txt is not available.
        
        Args:
            domain: Domain name
            
        Returns:
            Default RobotsInfo
        """
        return RobotsInfo(
            crawl_delay=1.0,  # Default to 1 second delay
            request_rate=None,
            can_fetch=True,   # Assume we can fetch if no robots.txt
            last_checked=time.time(),
            user_agent=self.user_agent
        )
    
    def get_crawl_delay(self, url: str) -> float:
        """
        Get the crawl delay for a URL from cached robots.txt info.
        
        Args:
            url: URL to check
            
        Returns:
            Crawl delay in seconds (default: 1.0)
        """
        domain = self._extract_domain(url)
        
        if domain in self.robots_cache:
            robots_info = self.robots_cache[domain]
            if robots_info.crawl_delay is not None:
                return robots_info.crawl_delay
        
        return 1.0  # Default crawl delay
    
    def can_fetch(self, url: str) -> bool:
        """
        Check if we can fetch a URL based on cached robots.txt info.
        
        Args:
            url: URL to check
            
        Returns:
            True if we can fetch the URL
        """
        domain = self._extract_domain(url)
        
        if domain in self.robots_cache:
            return self.robots_cache[domain].can_fetch
        
        return True  # Default to allowing if not checked
    
    def parse_request_rate(self, request_rate: str) -> Optional[Tuple[int, int]]:
        """
        Parse request rate string like "1/10s" into (requests, seconds).
        
        Args:
            request_rate: Request rate string from robots.txt
            
        Returns:
            Tuple of (requests, seconds) or None if can't parse
        """
        try:
            if '/' not in request_rate:
                return None
            
            parts = request_rate.split('/')
            if len(parts) != 2:
                return None
            
            requests = int(parts[0])
            time_part = parts[1].lower()
            
            # Parse time part
            if time_part.endswith('s'):
                seconds = int(time_part[:-1])
            elif time_part.endswith('m'):
                seconds = int(time_part[:-1]) * 60
            elif time_part.endswith('h'):
                seconds = int(time_part[:-1]) * 3600
            else:
                seconds = int(time_part)  # Assume seconds if no unit
            
            return (requests, seconds)
            
        except (ValueError, IndexError):
            return None
    
    def get_status(self) -> Dict[str, Dict]:
        """
        Get status of all cached robots.txt information.
        
        Returns:
            Dictionary with robots info for each domain
        """
        status = {}
        current_time = time.time()
        
        for domain, robots_info in self.robots_cache.items():
            age = current_time - robots_info.last_checked
            status[domain] = {
                'can_fetch': robots_info.can_fetch,
                'crawl_delay': robots_info.crawl_delay,
                'request_rate': robots_info.request_rate,
                'cache_age_seconds': age,
                'cache_expired': age > self.cache_ttl
            }
        
        return status
    
    def clear_cache(self, domain: Optional[str] = None):
        """
        Clear robots.txt cache.
        
        Args:
            domain: Specific domain to clear, or None to clear all
        """
        if domain:
            domain_key = self._extract_domain(domain)
            if domain_key in self.robots_cache:
                del self.robots_cache[domain_key]
                self.logger.info(f"Cleared robots.txt cache for {domain_key}")
        else:
            self.robots_cache.clear()
            self.logger.info("Cleared all robots.txt cache")


class RobotsCompliantRateLimiter:
    """Rate limiter that automatically respects robots.txt crawl delays."""
    
    def __init__(self, base_requests_per_minute: int = 60, user_agent: str = "ForumTracker/1.0"):
        self.base_rpm = base_requests_per_minute
        self.robots_checker = RobotsChecker(user_agent)
        self.domain_limiters: Dict[str, float] = {}  # domain -> last_request_time
        self.logger = logging.getLogger("robots_compliant_limiter")
    
    async def acquire(self, url: str) -> None:
        """
        Acquire permission to make a request, respecting robots.txt.
        
        Args:
            url: URL to request
        """
        # Check robots.txt first
        robots_info = await self.robots_checker.check_robots_txt(url)
        
        if not robots_info.can_fetch:
            raise PermissionError(f"robots.txt disallows fetching {url}")
        
        # Calculate delay based on robots.txt and base rate
        crawl_delay = robots_info.crawl_delay or (60.0 / self.base_rpm)
        
        # Enforce delay for this domain
        domain = self.robots_checker._extract_domain(url)
        await self._enforce_domain_delay(domain, crawl_delay)
    
    async def _enforce_domain_delay(self, domain: str, min_delay: float) -> None:
        """
        Enforce minimum delay between requests to a domain.
        
        Args:
            domain: Domain to enforce delay for
            min_delay: Minimum delay in seconds
        """
        current_time = time.time()
        
        if domain in self.domain_limiters:
            last_request = self.domain_limiters[domain]
            time_since_last = current_time - last_request
            
            if time_since_last < min_delay:
                wait_time = min_delay - time_since_last
                self.logger.debug(f"Waiting {wait_time:.2f}s for {domain} (crawl delay: {min_delay}s)")
                await asyncio.sleep(wait_time)
        
        self.domain_limiters[domain] = time.time()
    
    async def cleanup(self):
        """Cleanup resources."""
        await self.robots_checker.cleanup_session()
    
    def get_status(self) -> Dict[str, any]:
        """Get status of robots-compliant rate limiter."""
        current_time = time.time()
        
        domain_status = {}
        for domain, last_request in self.domain_limiters.items():
            domain_status[domain] = {
                'last_request_seconds_ago': current_time - last_request
            }
        
        return {
            'base_rpm': self.base_rpm,
            'domains': domain_status,
            'robots_cache': self.robots_checker.get_status()
        }
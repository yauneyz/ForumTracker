import asyncio
import time
import logging
from typing import Dict, Optional
from collections import deque
from dataclasses import dataclass


@dataclass
class RateLimitConfig:
    requests_per_minute: int
    burst_size: int = 10
    crawl_delay: float = 1.0


class TokenBucketRateLimiter:
    """Token bucket rate limiter for controlling request rates."""
    
    def __init__(self, config: RateLimitConfig):
        self.requests_per_minute = config.requests_per_minute
        self.burst_size = min(config.burst_size, config.requests_per_minute)
        self.crawl_delay = config.crawl_delay
        
        # Token bucket parameters
        self.tokens = self.burst_size
        self.last_refill = time.time()
        self.refill_rate = self.requests_per_minute / 60.0  # tokens per second
        
        # Minimum delay between requests
        self.last_request_time = 0
        
        self.lock = asyncio.Lock()
        self.logger = logging.getLogger(f"rate_limiter")
    
    async def acquire(self) -> None:
        """
        Acquire permission to make a request.
        Blocks until permission is granted.
        """
        async with self.lock:
            await self._wait_for_token()
            await self._enforce_crawl_delay()
    
    async def _wait_for_token(self) -> None:
        """Wait until a token is available."""
        while True:
            self._refill_tokens()
            
            if self.tokens >= 1:
                self.tokens -= 1
                break
            
            # Calculate how long to wait for next token
            wait_time = (1 - self.tokens) / self.refill_rate
            await asyncio.sleep(min(wait_time, 1.0))  # Cap wait time at 1 second
    
    def _refill_tokens(self) -> None:
        """Refill tokens based on elapsed time."""
        now = time.time()
        elapsed = now - self.last_refill
        
        # Add tokens based on elapsed time
        tokens_to_add = elapsed * self.refill_rate
        self.tokens = min(self.burst_size, self.tokens + tokens_to_add)
        self.last_refill = now
    
    async def _enforce_crawl_delay(self) -> None:
        """Enforce minimum delay between requests."""
        now = time.time()
        time_since_last = now - self.last_request_time
        
        if time_since_last < self.crawl_delay:
            wait_time = self.crawl_delay - time_since_last
            await asyncio.sleep(wait_time)
        
        self.last_request_time = time.time()
    
    def get_status(self) -> Dict[str, float]:
        """Get current rate limiter status."""
        self._refill_tokens()
        return {
            'available_tokens': self.tokens,
            'max_tokens': self.burst_size,
            'refill_rate': self.refill_rate,
            'time_since_last_request': time.time() - self.last_request_time
        }


class SlidingWindowRateLimiter:
    """Sliding window rate limiter for tracking request history."""
    
    def __init__(self, config: RateLimitConfig):
        self.requests_per_minute = config.requests_per_minute
        self.crawl_delay = config.crawl_delay
        
        # Sliding window to track request timestamps
        self.request_times = deque()
        self.window_size = 60  # 60 seconds
        
        self.last_request_time = 0
        self.lock = asyncio.Lock()
        self.logger = logging.getLogger("sliding_rate_limiter")
    
    async def acquire(self) -> None:
        """Acquire permission to make a request."""
        async with self.lock:
            await self._wait_for_window_capacity()
            await self._enforce_crawl_delay()
            
            # Record this request
            now = time.time()
            self.request_times.append(now)
    
    async def _wait_for_window_capacity(self) -> None:
        """Wait until there's capacity in the sliding window."""
        while True:
            now = time.time()
            self._cleanup_old_requests(now)
            
            if len(self.request_times) < self.requests_per_minute:
                break
            
            # Calculate when the oldest request will expire
            oldest_request = self.request_times[0]
            wait_time = (oldest_request + self.window_size) - now
            
            if wait_time > 0:
                await asyncio.sleep(min(wait_time, 1.0))
            else:
                # This shouldn't happen due to cleanup, but just in case
                self.request_times.popleft()
    
    def _cleanup_old_requests(self, current_time: float) -> None:
        """Remove requests older than the window size."""
        cutoff_time = current_time - self.window_size
        
        while self.request_times and self.request_times[0] < cutoff_time:
            self.request_times.popleft()
    
    async def _enforce_crawl_delay(self) -> None:
        """Enforce minimum delay between requests."""
        now = time.time()
        time_since_last = now - self.last_request_time
        
        if time_since_last < self.crawl_delay:
            wait_time = self.crawl_delay - time_since_last
            await asyncio.sleep(wait_time)
        
        self.last_request_time = time.time()
    
    def get_status(self) -> Dict[str, any]:
        """Get current rate limiter status."""
        now = time.time()
        self._cleanup_old_requests(now)
        
        return {
            'requests_in_window': len(self.request_times),
            'max_requests': self.requests_per_minute,
            'window_size_seconds': self.window_size,
            'time_since_last_request': now - self.last_request_time
        }


class MultiSiteRateLimiter:
    """Manages rate limiters for multiple sites."""
    
    def __init__(self):
        self.limiters: Dict[str, TokenBucketRateLimiter] = {}
        self.logger = logging.getLogger("multi_site_rate_limiter")
    
    def add_site(self, site_name: str, config: RateLimitConfig) -> None:
        """Add a rate limiter for a specific site."""
        self.limiters[site_name] = TokenBucketRateLimiter(config)
        self.logger.info(f"Added rate limiter for {site_name}: {config.requests_per_minute} RPM")
    
    async def acquire(self, site_name: str) -> None:
        """Acquire permission to make a request to a specific site."""
        if site_name not in self.limiters:
            self.logger.warning(f"No rate limiter configured for site: {site_name}")
            return
        
        await self.limiters[site_name].acquire()
    
    def get_status(self, site_name: Optional[str] = None) -> Dict[str, Dict]:
        """Get status for all or specific site rate limiters."""
        if site_name:
            if site_name in self.limiters:
                return {site_name: self.limiters[site_name].get_status()}
            else:
                return {}
        
        return {
            site: limiter.get_status()
            for site, limiter in self.limiters.items()
        }
    
    def has_site(self, site_name: str) -> bool:
        """Check if a site has a configured rate limiter."""
        return site_name in self.limiters


class AdaptiveRateLimiter:
    """Rate limiter that adapts based on server responses."""
    
    def __init__(self, base_config: RateLimitConfig):
        self.base_config = base_config
        self.current_config = RateLimitConfig(
            requests_per_minute=base_config.requests_per_minute,
            burst_size=base_config.burst_size,
            crawl_delay=base_config.crawl_delay
        )
        
        self.limiter = TokenBucketRateLimiter(self.current_config)
        
        # Adaptation parameters
        self.consecutive_errors = 0
        self.consecutive_successes = 0
        self.max_backoff_factor = 8
        self.current_backoff_factor = 1
        
        self.logger = logging.getLogger("adaptive_rate_limiter")
    
    async def acquire(self) -> None:
        """Acquire permission to make a request."""
        await self.limiter.acquire()
    
    def report_success(self) -> None:
        """Report a successful request."""
        self.consecutive_errors = 0
        self.consecutive_successes += 1
        
        # Gradually increase rate if we've had many successes
        if self.consecutive_successes >= 10 and self.current_backoff_factor > 1:
            self._decrease_backoff()
            self.consecutive_successes = 0
    
    def report_rate_limit_error(self) -> None:
        """Report a rate limiting error (429, etc.)."""
        self.consecutive_successes = 0
        self.consecutive_errors += 1
        
        # Increase backoff after rate limit errors
        if self.consecutive_errors >= 2:
            self._increase_backoff()
            self.consecutive_errors = 0
    
    def report_server_error(self) -> None:
        """Report a server error (5xx)."""
        self.consecutive_successes = 0
        self.consecutive_errors += 1
        
        # Increase backoff after multiple server errors
        if self.consecutive_errors >= 3:
            self._increase_backoff()
            self.consecutive_errors = 0
    
    def _increase_backoff(self) -> None:
        """Increase the backoff factor (slow down requests)."""
        old_factor = self.current_backoff_factor
        self.current_backoff_factor = min(
            self.max_backoff_factor,
            self.current_backoff_factor * 2
        )
        
        if self.current_backoff_factor != old_factor:
            self._update_limiter()
            self.logger.warning(
                f"Increased backoff factor to {self.current_backoff_factor}x "
                f"(RPM: {self.current_config.requests_per_minute})"
            )
    
    def _decrease_backoff(self) -> None:
        """Decrease the backoff factor (speed up requests)."""
        old_factor = self.current_backoff_factor
        self.current_backoff_factor = max(1, self.current_backoff_factor / 2)
        
        if self.current_backoff_factor != old_factor:
            self._update_limiter()
            self.logger.info(
                f"Decreased backoff factor to {self.current_backoff_factor}x "
                f"(RPM: {self.current_config.requests_per_minute})"
            )
    
    def _update_limiter(self) -> None:
        """Update the underlying rate limiter with new config."""
        self.current_config = RateLimitConfig(
            requests_per_minute=max(1, int(self.base_config.requests_per_minute / self.current_backoff_factor)),
            burst_size=max(1, int(self.base_config.burst_size / self.current_backoff_factor)),
            crawl_delay=self.base_config.crawl_delay * self.current_backoff_factor
        )
        
        self.limiter = TokenBucketRateLimiter(self.current_config)
    
    def get_status(self) -> Dict[str, any]:
        """Get current adaptive rate limiter status."""
        base_status = self.limiter.get_status()
        base_status.update({
            'backoff_factor': self.current_backoff_factor,
            'consecutive_errors': self.consecutive_errors,
            'consecutive_successes': self.consecutive_successes,
            'base_rpm': self.base_config.requests_per_minute,
            'current_rpm': self.current_config.requests_per_minute
        })
        return base_status
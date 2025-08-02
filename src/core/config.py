import yaml
import os
from pathlib import Path
from typing import Dict, Any, List
from dataclasses import dataclass


@dataclass
class SiteConfig:
    name: str
    enabled: bool
    config_file: str
    config: Dict[str, Any] = None


@dataclass
class StorageConfig:
    database_path: str
    parquet_path: str
    log_path: str


@dataclass
class TimingConfig:
    discovery_interval: int
    tracking_interval: int
    cleanup_interval: int


@dataclass
class ThreadingConfig:
    discovery_workers: int
    tracking_workers: int
    max_retries: int


@dataclass
class LifecycleConfig:
    max_tracking_age_days: int
    min_activity_threshold: int
    retirement_check_interval: int


@dataclass
class RateLimitConfig:
    default_rpm: int
    burst_size: int
    respect_robots_txt: bool


@dataclass
class LoggingConfig:
    level: str
    format: str
    max_file_size_mb: int
    backup_count: int


class Config:
    def __init__(self, config_path: str = "config/settings.yaml"):
        self.config_path = Path(config_path)
        self.config_dir = self.config_path.parent
        self._load_config()
    
    def _load_config(self):
        with open(self.config_path, 'r') as f:
            config_data = yaml.safe_load(f)
        
        # Load main configuration sections
        self.storage = StorageConfig(**config_data['storage'])
        self.timing = TimingConfig(**config_data['timing'])
        self.threading = ThreadingConfig(**config_data['threading'])
        self.lifecycle = LifecycleConfig(**config_data['lifecycle'])
        self.rate_limiting = RateLimitConfig(**config_data['rate_limiting'])
        self.logging = LoggingConfig(**config_data['logging'])
        
        # Load site configurations
        self.sites = []
        for site_data in config_data['sites']:
            site_config = SiteConfig(**site_data)
            if site_config.enabled:
                site_config.config = self._load_site_config(site_config.config_file)
            self.sites.append(site_config)
    
    def _load_site_config(self, config_file: str) -> Dict[str, Any]:
        config_path = self.config_dir / config_file
        with open(config_path, 'r') as f:
            return yaml.safe_load(f)
    
    def get_enabled_sites(self) -> List[SiteConfig]:
        return [site for site in self.sites if site.enabled]
    
    def get_site_config(self, site_name: str) -> SiteConfig:
        for site in self.sites:
            if site.name == site_name:
                return site
        raise ValueError(f"Site '{site_name}' not found in configuration")
    
    def expand_paths(self, base_dir: str = "."):
        base_path = Path(base_dir)
        self.storage.database_path = str(base_path / self.storage.database_path)
        self.storage.parquet_path = str(base_path / self.storage.parquet_path)
        self.storage.log_path = str(base_path / self.storage.log_path)
        
        # Ensure directories exist
        Path(self.storage.parquet_path).mkdir(parents=True, exist_ok=True)
        Path(self.storage.log_path).mkdir(parents=True, exist_ok=True)
        Path(self.storage.database_path).parent.mkdir(parents=True, exist_ok=True)
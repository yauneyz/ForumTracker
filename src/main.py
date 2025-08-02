#!/usr/bin/env python3
"""
Forum Tracker - Main Entry Point

A configurable data collection system for tracking forum post metrics over time.
Supports Hacker News and Reddit with extensible architecture for other sites.
"""

import asyncio
import argparse
import json
import sys
import os
from pathlib import Path
import signal
from datetime import datetime

# Add the src directory to the path
sys.path.insert(0, str(Path(__file__).parent))

from core.scheduler import ForumTracker
from core.config import Config
from core.post_manager import PostManager
from core.data_writer import ParquetDataWriter


class ForumTrackerCLI:
    """Command-line interface for the Forum Tracker."""
    
    def __init__(self):
        self.tracker = None
    
    def create_parser(self) -> argparse.ArgumentParser:
        """Create command-line argument parser."""
        parser = argparse.ArgumentParser(
            description="Forum Tracker - Track forum post metrics over time",
            formatter_class=argparse.RawDescriptionHelpFormatter,
            epilog="""
Examples:
  %(prog)s run                          # Start tracking with default config
  %(prog)s run --config my_config.yaml # Start with custom config
  %(prog)s status                       # Show current status
  %(prog)s stats                        # Show detailed statistics
  %(prog)s export --site hackernews     # Export data for analysis
            """
        )
        
        parser.add_argument(
            "--config", "-c",
            default="config/settings.yaml",
            help="Configuration file path (default: config/settings.yaml)"
        )
        
        parser.add_argument(
            "--verbose", "-v",
            action="store_true",
            help="Enable verbose logging"
        )
        
        subparsers = parser.add_subparsers(dest="command", help="Available commands")
        
        # Run command
        run_parser = subparsers.add_parser("run", help="Start the forum tracker")
        run_parser.add_argument(
            "--daemon", "-d",
            action="store_true",
            help="Run as daemon (background process)"
        )
        
        # Status command
        status_parser = subparsers.add_parser("status", help="Show tracker status")
        status_parser.add_argument(
            "--json",
            action="store_true",
            help="Output status as JSON"
        )
        
        # Stats command
        stats_parser = subparsers.add_parser("stats", help="Show detailed statistics")
        stats_parser.add_argument(
            "--site",
            help="Show stats for specific site only"
        )
        
        # Export command
        export_parser = subparsers.add_parser("export", help="Export data for analysis")
        export_parser.add_argument(
            "--site",
            help="Export data for specific site only"
        )
        export_parser.add_argument(
            "--format",
            choices=["csv", "parquet", "json"],
            default="csv",
            help="Export format (default: csv)"
        )
        export_parser.add_argument(
            "--output", "-o",
            help="Output file path"
        )
        export_parser.add_argument(
            "--days",
            type=int,
            default=7,
            help="Number of days to export (default: 7)"
        )
        
        # Test command
        test_parser = subparsers.add_parser("test", help="Test configuration and connections")
        test_parser.add_argument(
            "--site",
            help="Test specific site only"
        )
        
        # Setup command
        setup_parser = subparsers.add_parser("setup", help="Setup and initialize the system")
        setup_parser.add_argument(
            "--force",
            action="store_true",
            help="Force setup even if already initialized"
        )
        
        return parser
    
    async def run_tracker(self, args):
        """Run the main tracker."""
        try:
            print("Starting Forum Tracker...")
            self.tracker = ForumTracker(args.config)
            
            if args.daemon:
                print("Running in daemon mode...")
                # In a real implementation, you'd use proper daemonization
                # For now, just run normally
            
            await self.tracker.start()
            
        except KeyboardInterrupt:
            print("\nShutdown requested by user")
        except Exception as e:
            print(f"Error: {e}")
            return 1
        finally:
            if self.tracker:
                await self.tracker.stop()
        
        return 0
    
    async def show_status(self, args):
        """Show tracker status."""
        try:
            config = Config(args.config)
            config.expand_paths()
            
            # Create temporary tracker instance to get status
            tracker = ForumTracker(args.config)
            status = tracker.get_status()
            
            if args.json:
                print(json.dumps(status, indent=2, default=str))
            else:
                self._print_status(status)
            
            return 0
            
        except Exception as e:
            print(f"Error getting status: {e}")
            return 1
    
    def _print_status(self, status):
        """Print status in human-readable format."""
        print("=== Forum Tracker Status ===")
        print(f"Running: {status['running']}")
        print()
        
        print("=== Post Statistics ===")
        if 'total' in status['post_stats']:
            total = status['post_stats']['total']
            print(f"Total posts: {total.get('total', 0)}")
            print(f"Active posts: {total.get('active', 0)}")
            print(f"Retired posts: {total.get('retired', 0)}")
        
        print("\nPer-site breakdown:")
        for site, stats in status['post_stats'].items():
            if site != 'total':
                active = stats.get('active', 0)
                retired = stats.get('retired', 0)
                print(f"  {site}: {active} active, {retired} retired")
        
        print("\n=== Storage Statistics ===")
        storage = status['storage_stats']
        print(f"Data size: {storage.get('total_size_mb', 0):.2f} MB")
        print(f"Files: {storage.get('file_count', 0)}")
        print(f"Partitions: {storage.get('partition_count', 0)}")
        
        print("\n=== Rate Limiters ===")
        for site, limiter_stats in status['rate_limiters'].items():
            current_rpm = limiter_stats.get('current_rpm', 0)
            backoff = limiter_stats.get('backoff_factor', 1)
            print(f"  {site}: {current_rpm} RPM (backoff: {backoff}x)")
        
        print("\n=== Last Activities ===")
        for site, last_discovery in status['last_discovery'].items():
            discovery_str = last_discovery if last_discovery else "Never"
            print(f"  {site} discovery: {discovery_str}")
        
        cleanup_str = status['last_cleanup'] if status['last_cleanup'] else "Never"
        print(f"  Last cleanup: {cleanup_str}")
    
    async def show_stats(self, args):
        """Show detailed statistics."""
        try:
            config = Config(args.config)
            config.expand_paths()
            
            post_manager = PostManager(config.storage.database_path)
            data_writer = ParquetDataWriter(config.storage.parquet_path)
            
            stats = post_manager.get_stats()
            storage_stats = data_writer.get_storage_stats()
            
            print("=== Detailed Statistics ===")
            print(f"Storage: {storage_stats}")
            print(f"Posts: {stats}")
            
            return 0
            
        except Exception as e:
            print(f"Error getting stats: {e}")
            return 1
    
    async def export_data(self, args):
        """Export data for analysis."""
        try:
            config = Config(args.config)
            config.expand_paths()
            
            data_writer = ParquetDataWriter(config.storage.parquet_path)
            
            # Calculate date range
            from datetime import date, timedelta
            end_date = date.today()
            start_date = end_date - timedelta(days=args.days)
            
            # Read data
            df = data_writer.read_data(
                site=args.site,
                start_date=start_date,
                end_date=end_date
            )
            
            if df.empty:
                print("No data found for the specified criteria")
                return 1
            
            # Determine output file
            if args.output:
                output_file = args.output
            else:
                site_suffix = f"_{args.site}" if args.site else ""
                output_file = f"forum_data{site_suffix}_{start_date}_{end_date}.{args.format}"
            
            # Export data
            if args.format == "csv":
                df.to_csv(output_file, index=False)
            elif args.format == "parquet":
                df.to_parquet(output_file)
            elif args.format == "json":
                df.to_json(output_file, orient="records", date_format="iso")
            
            print(f"Exported {len(df)} records to {output_file}")
            return 0
            
        except Exception as e:
            print(f"Error exporting data: {e}")
            return 1
    
    async def test_config(self, args):
        """Test configuration and connections."""
        try:
            config = Config(args.config)
            config.expand_paths()
            
            print("=== Testing Configuration ===")
            print(f"Config file: {args.config}")
            print("✓ Configuration loaded successfully")
            
            # Test database connection
            try:
                post_manager = PostManager(config.storage.database_path)
                print("✓ Database connection successful")
            except Exception as e:
                print(f"✗ Database connection failed: {e}")
                return 1
            
            # Test parquet storage
            try:
                data_writer = ParquetDataWriter(config.storage.parquet_path)
                print("✓ Parquet storage initialized")
            except Exception as e:
                print(f"✗ Parquet storage failed: {e}")
                return 1
            
            # Test scrapers
            enabled_sites = config.get_enabled_sites()
            if not enabled_sites:
                print("✗ No sites enabled in configuration")
                return 1
            
            for site_config in enabled_sites:
                if args.site and site_config.name != args.site:
                    continue
                
                print(f"\nTesting {site_config.name}...")
                
                try:
                    if site_config.name == 'hackernews':
                        from scrapers.hackernews import HackerNewsScraper
                        scraper = HackerNewsScraper(site_config.name, site_config.config)
                    elif site_config.name == 'reddit':
                        from scrapers.reddit import RedditScraper
                        scraper = RedditScraper(site_config.name, site_config.config)
                        
                        # Test Reddit authentication
                        auth_success = await scraper.authenticate()
                        if not auth_success:
                            print(f"✗ {site_config.name} authentication failed")
                            continue
                    else:
                        print(f"✗ Unknown site type: {site_config.name}")
                        continue
                    
                    print(f"✓ {site_config.name} scraper initialized")
                    
                    # Test a simple discovery
                    print(f"  Testing discovery...")
                    discovered = await scraper.discover_posts()
                    print(f"  Found {len(discovered)} posts")
                    
                    if hasattr(scraper, 'cleanup_session'):
                        await scraper.cleanup_session()
                    
                except Exception as e:
                    print(f"✗ {site_config.name} test failed: {e}")
                    continue
            
            print("\n✓ All tests completed")
            return 0
            
        except Exception as e:
            print(f"Configuration test failed: {e}")
            return 1
    
    async def setup_system(self, args):
        """Setup and initialize the system."""
        try:
            config = Config(args.config)
            config.expand_paths()
            
            print("=== Setting up Forum Tracker ===")
            
            # Create directories
            os.makedirs(config.storage.parquet_path, exist_ok=True)
            os.makedirs(config.storage.log_path, exist_ok=True)
            os.makedirs(os.path.dirname(config.storage.database_path), exist_ok=True)
            
            print("✓ Created storage directories")
            
            # Initialize database
            post_manager = PostManager(config.storage.database_path)
            print("✓ Initialized database")
            
            # Initialize parquet storage
            data_writer = ParquetDataWriter(config.storage.parquet_path)
            print("✓ Initialized parquet storage")
            
            print("\nSetup complete! You can now run:")
            print(f"  python {sys.argv[0]} test    # Test your configuration")
            print(f"  python {sys.argv[0]} run     # Start tracking")
            
            return 0
            
        except Exception as e:
            print(f"Setup failed: {e}")
            return 1
    
    async def main(self):
        """Main CLI entry point."""
        parser = self.create_parser()
        args = parser.parse_args()
        
        if not args.command:
            parser.print_help()
            return 1
        
        # Set up signal handling
        def signal_handler(signum, frame):
            if self.tracker:
                asyncio.create_task(self.tracker.stop())
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
        # Route to command handlers
        if args.command == "run":
            return await self.run_tracker(args)
        elif args.command == "status":
            return await self.show_status(args)
        elif args.command == "stats":
            return await self.show_stats(args)
        elif args.command == "export":
            return await self.export_data(args)
        elif args.command == "test":
            return await self.test_config(args)
        elif args.command == "setup":
            return await self.setup_system(args)
        else:
            print(f"Unknown command: {args.command}")
            return 1


def main():
    """Entry point for the CLI."""
    cli = ForumTrackerCLI()
    
    try:
        exit_code = asyncio.run(cli.main())
        sys.exit(exit_code)
    except KeyboardInterrupt:
        print("\nInterrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
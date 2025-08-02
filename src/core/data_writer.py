import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import logging
from datetime import datetime, date, timezone
from pathlib import Path
from typing import List, Dict, Any, Optional
from dataclasses import asdict
import os

from scrapers.base import PostData


class ParquetDataWriter:
    """Manages writing post data to parquet files with partitioning."""
    
    def __init__(self, base_path: str):
        self.base_path = Path(base_path)
        self.base_path.mkdir(parents=True, exist_ok=True)
        self.logger = logging.getLogger("data_writer")
        
        # Define the schema for consistent data types
        self.schema = pa.schema([
            pa.field('timestamp', pa.timestamp('us', tz='UTC')),
            pa.field('site', pa.string()),
            pa.field('post_id', pa.string()),
            pa.field('title', pa.string()),
            pa.field('url', pa.string()),
            pa.field('author', pa.string()),
            pa.field('created_at', pa.timestamp('us', tz='UTC')),
            pa.field('score', pa.int64()),
            pa.field('comment_count', pa.int64()),
            pa.field('raw_data', pa.string())  # JSON string for flexibility
        ])
    
    def write_posts(self, posts: List[PostData], partition_by_date: bool = True) -> bool:
        """
        Write post data to parquet files.
        
        Args:
            posts: List of PostData objects to write
            partition_by_date: Whether to partition by date
            
        Returns:
            True if successful, False otherwise
        """
        if not posts:
            return True
        
        try:
            # Convert posts to DataFrame
            df = self._posts_to_dataframe(posts)
            
            if partition_by_date:
                # Add date column for partitioning
                df['date'] = df['timestamp'].dt.date
                
                # Group by date and write each partition
                for date_val, group_df in df.groupby('date'):
                    group_df = group_df.drop('date', axis=1)  # Remove partition column
                    self._write_partition(group_df, date_val)
            else:
                # Write all data to a single file
                self._write_single_file(df)
            
            self.logger.info(f"Successfully wrote {len(posts)} posts to parquet")
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to write posts to parquet: {e}")
            return False
    
    def _posts_to_dataframe(self, posts: List[PostData]) -> pd.DataFrame:
        """Convert list of PostData to DataFrame with proper types."""
        data = []
        
        for post in posts:
            # Convert PostData to dictionary
            post_dict = asdict(post)
            
            # Handle raw_data - convert to JSON string if it exists
            raw_data = post_dict.pop('raw_data', None)
            post_dict['raw_data'] = pd.Series([raw_data]).astype('string')[0] if raw_data else None
            
            # Ensure datetime objects are timezone-aware (UTC)
            for datetime_field in ['timestamp', 'created_at']:
                if post_dict[datetime_field] and post_dict[datetime_field].tzinfo is None:
                    post_dict[datetime_field] = post_dict[datetime_field].replace(tzinfo=timezone.utc)
            
            data.append(post_dict)
        
        df = pd.DataFrame(data)
        
        # Ensure proper data types
        df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True)
        df['created_at'] = pd.to_datetime(df['created_at'], utc=True)
        df['score'] = df['score'].astype('Int64')  # Nullable integer
        df['comment_count'] = df['comment_count'].astype('Int64')
        df['site'] = df['site'].astype('string')
        df['post_id'] = df['post_id'].astype('string')
        df['title'] = df['title'].astype('string')
        df['url'] = df['url'].astype('string')
        df['author'] = df['author'].astype('string')
        df['raw_data'] = df['raw_data'].astype('string')
        
        return df
    
    def _write_partition(self, df: pd.DataFrame, date_val: date) -> None:
        """Write DataFrame to a date-partitioned file."""
        partition_dir = self.base_path / f"date={date_val.isoformat()}"
        partition_dir.mkdir(parents=True, exist_ok=True)
        
        # Create filename with timestamp to avoid conflicts
        timestamp = datetime.now(timezone.utc).strftime("%H%M%S")
        filename = f"posts_{timestamp}.parquet"
        file_path = partition_dir / filename
        
        # Write to parquet with compression
        table = pa.Table.from_pandas(df, schema=self.schema, preserve_index=False)
        pq.write_table(table, file_path, compression='snappy')
        
        self.logger.debug(f"Wrote partition {date_val} with {len(df)} records")
    
    def _write_single_file(self, df: pd.DataFrame) -> None:
        """Write DataFrame to a single file."""
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        filename = f"posts_{timestamp}.parquet"
        file_path = self.base_path / filename
        
        # Write to parquet with compression
        table = pa.Table.from_pandas(df, schema=self.schema, preserve_index=False)
        pq.write_table(table, file_path, compression='snappy')
        
        self.logger.debug(f"Wrote single file with {len(df)} records")
    
    def read_data(self, 
                  site: Optional[str] = None,
                  start_date: Optional[date] = None,
                  end_date: Optional[date] = None,
                  post_ids: Optional[List[str]] = None) -> pd.DataFrame:
        """
        Read post data from parquet files with filtering.
        
        Args:
            site: Filter by site name
            start_date: Start date for filtering
            end_date: End date for filtering  
            post_ids: Filter by specific post IDs
            
        Returns:
            DataFrame with filtered data
        """
        try:
            # Build filters
            filters = []
            
            if start_date:
                filters.append(('date', '>=', start_date))
            if end_date:
                filters.append(('date', '<=', end_date))
            
            # Read parquet dataset
            dataset = pq.ParquetDataset(str(self.base_path), 
                                      filters=filters if filters else None)
            table = dataset.read()
            df = table.to_pandas()
            
            # Apply additional filters
            if site:
                df = df[df['site'] == site]
            
            if post_ids:
                df = df[df['post_id'].isin(post_ids)]
            
            return df
            
        except Exception as e:
            self.logger.error(f"Failed to read parquet data: {e}")
            return pd.DataFrame()
    
    def get_latest_data_for_posts(self, post_ids: List[str], site: str) -> pd.DataFrame:
        """
        Get the most recent data for specific posts.
        
        Args:
            post_ids: List of post IDs to get data for
            site: Site name
            
        Returns:
            DataFrame with latest data for each post
        """
        df = self.read_data(site=site, post_ids=post_ids)
        
        if df.empty:
            return df
        
        # Get the most recent record for each post
        latest_df = df.sort_values('timestamp').groupby('post_id').tail(1)
        return latest_df.reset_index(drop=True)
    
    def get_time_series(self, post_id: str, site: str) -> pd.DataFrame:
        """
        Get time series data for a specific post.
        
        Args:
            post_id: Post ID
            site: Site name
            
        Returns:
            DataFrame with time series data for the post
        """
        df = self.read_data(site=site, post_ids=[post_id])
        
        if df.empty:
            return df
        
        # Sort by timestamp and return
        return df.sort_values('timestamp').reset_index(drop=True)
    
    def compact_partitions(self, days_to_compact: int = 7) -> bool:
        """
        Compact old partitions to reduce file count.
        
        Args:
            days_to_compact: Compact partitions older than this many days
            
        Returns:
            True if successful
        """
        try:
            cutoff_date = date.today() - pd.Timedelta(days=days_to_compact)
            
            # Find partitions to compact
            partitions_to_compact = []
            for partition_dir in self.base_path.iterdir():
                if partition_dir.is_dir() and partition_dir.name.startswith('date='):
                    partition_date = date.fromisoformat(partition_dir.name.split('=')[1])
                    if partition_date < cutoff_date:
                        partitions_to_compact.append((partition_date, partition_dir))
            
            # Compact each old partition
            for partition_date, partition_dir in partitions_to_compact:
                parquet_files = list(partition_dir.glob('*.parquet'))
                if len(parquet_files) > 1:
                    # Read all files in partition
                    dfs = []
                    for file_path in parquet_files:
                        df = pd.read_parquet(file_path)
                        dfs.append(df)
                    
                    if dfs:
                        # Combine and write as single file
                        combined_df = pd.concat(dfs, ignore_index=True)
                        
                        # Remove old files
                        for file_path in parquet_files:
                            file_path.unlink()
                        
                        # Write compacted file
                        compacted_file = partition_dir / f"posts_compacted.parquet"
                        table = pa.Table.from_pandas(combined_df, schema=self.schema, preserve_index=False)
                        pq.write_table(table, compacted_file, compression='snappy')
                        
                        self.logger.info(f"Compacted {len(parquet_files)} files in partition {partition_date}")
            
            return True
            
        except Exception as e:
            self.logger.error(f"Failed to compact partitions: {e}")
            return False
    
    def get_storage_stats(self) -> Dict[str, Any]:
        """
        Get storage statistics.
        
        Returns:
            Dictionary with storage statistics
        """
        try:
            total_size = 0
            file_count = 0
            partition_count = 0
            
            for item in self.base_path.rglob('*'):
                if item.is_file() and item.suffix == '.parquet':
                    total_size += item.stat().st_size
                    file_count += 1
                elif item.is_dir() and item.name.startswith('date='):
                    partition_count += 1
            
            return {
                'total_size_mb': round(total_size / (1024 * 1024), 2),
                'file_count': file_count,
                'partition_count': partition_count,
                'base_path': str(self.base_path)
            }
            
        except Exception as e:
            self.logger.error(f"Failed to get storage stats: {e}")
            return {}
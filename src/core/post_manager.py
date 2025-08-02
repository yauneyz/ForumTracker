import sqlite3
import logging
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Dict, Any, Tuple
from dataclasses import dataclass
from pathlib import Path
import json


@dataclass
class TrackedPost:
    post_id: str
    site: str
    url: Optional[str]
    discovered_at: datetime
    last_updated: datetime
    next_update: datetime
    status: str  # 'active', 'retired', 'error'
    activity_score: float
    last_score_increase_time: Optional[datetime] = None
    previous_score: int = 0
    metadata: Dict[str, Any] = None


class PostManager:
    """Manages the SQLite database for tracking posts."""
    
    def __init__(self, db_path: str):
        self.db_path = db_path
        self.logger = logging.getLogger("post_manager")
        self._init_database()
    
    def _init_database(self):
        """Initialize the database with required tables."""
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS tracked_posts (
                    post_id TEXT NOT NULL,
                    site TEXT NOT NULL,
                    url TEXT,
                    discovered_at TIMESTAMP NOT NULL,
                    last_updated TIMESTAMP NOT NULL,
                    next_update TIMESTAMP NOT NULL,
                    status TEXT NOT NULL DEFAULT 'active',
                    activity_score REAL NOT NULL DEFAULT 0.0,
                    last_score_increase_time TIMESTAMP,
                    previous_score INTEGER DEFAULT 0,
                    metadata TEXT,
                    PRIMARY KEY (post_id, site)
                )
            """)
            
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_next_update 
                ON tracked_posts(next_update)
            """)
            
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_status 
                ON tracked_posts(status)
            """)
            
            conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_site 
                ON tracked_posts(site)
            """)
            
            conn.execute("""
                CREATE TABLE IF NOT EXISTS site_metadata (
                    site TEXT PRIMARY KEY,
                    last_discovery TIMESTAMP,
                    last_cleanup TIMESTAMP,
                    metadata TEXT
                )
            """)
            
            # Handle migrations for existing databases
            self._migrate_database(conn)
            
            conn.commit()
    
    def _migrate_database(self, conn):
        """Handle database migrations for schema changes."""
        try:
            # Check if new columns exist, if not add them
            cursor = conn.execute("PRAGMA table_info(tracked_posts)")
            columns = [column[1] for column in cursor.fetchall()]
            
            if 'last_score_increase_time' not in columns:
                conn.execute("ALTER TABLE tracked_posts ADD COLUMN last_score_increase_time TIMESTAMP")
                self.logger.info("Added last_score_increase_time column")
            
            if 'previous_score' not in columns:
                conn.execute("ALTER TABLE tracked_posts ADD COLUMN previous_score INTEGER DEFAULT 0")
                self.logger.info("Added previous_score column")
                
        except Exception as e:
            self.logger.error(f"Database migration failed: {e}")
    
    def add_post(self, post_id: str, site: str, url: Optional[str] = None, 
                 metadata: Optional[Dict[str, Any]] = None) -> bool:
        """
        Add a new post to tracking.
        
        Args:
            post_id: Unique identifier for the post
            site: Site name (e.g., 'hackernews', 'reddit')
            url: Optional URL for the post
            metadata: Optional metadata dictionary
            
        Returns:
            True if added successfully, False if already exists
        """
        now = datetime.now(timezone.utc)
        metadata_json = json.dumps(metadata) if metadata else None
        
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.execute("""
                    INSERT INTO tracked_posts 
                    (post_id, site, url, discovered_at, last_updated, next_update, 
                     status, activity_score, metadata)
                    VALUES (?, ?, ?, ?, ?, ?, 'active', 0.0, ?)
                """, (post_id, site, url, now, now, now, metadata_json))
                conn.commit()
                self.logger.info(f"Added post {site}:{post_id} to tracking")
                return True
        except sqlite3.IntegrityError:
            self.logger.debug(f"Post {site}:{post_id} already exists")
            return False
        except Exception as e:
            self.logger.error(f"Failed to add post {site}:{post_id}: {e}")
            return False
    
    def get_posts_due_for_update(self, limit: Optional[int] = None) -> List[TrackedPost]:
        """
        Get posts that are due for updating.
        
        Args:
            limit: Maximum number of posts to return
            
        Returns:
            List of tracked posts due for update
        """
        now = datetime.now(timezone.utc)
        query = """
            SELECT post_id, site, url, discovered_at, last_updated, next_update,
                   status, activity_score, last_score_increase_time, previous_score, metadata
            FROM tracked_posts
            WHERE status = 'active' AND next_update <= ?
            ORDER BY next_update ASC
        """
        
        if limit:
            query += f" LIMIT {limit}"
        
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute(query, (now,))
            
            posts = []
            for row in cursor:
                metadata = json.loads(row['metadata']) if row['metadata'] else {}
                
                # Handle optional datetime fields
                last_score_increase_time = None
                if row['last_score_increase_time']:
                    last_score_increase_time = datetime.fromisoformat(row['last_score_increase_time'])
                
                post = TrackedPost(
                    post_id=row['post_id'],
                    site=row['site'],
                    url=row['url'],
                    discovered_at=datetime.fromisoformat(row['discovered_at']),
                    last_updated=datetime.fromisoformat(row['last_updated']),
                    next_update=datetime.fromisoformat(row['next_update']),
                    status=row['status'],
                    activity_score=row['activity_score'],
                    last_score_increase_time=last_score_increase_time,
                    previous_score=row['previous_score'] or 0,
                    metadata=metadata
                )
                posts.append(post)
            
            return posts
    
    def update_post(self, post_id: str, site: str, activity_score: float, 
                    next_update: datetime, metadata: Optional[Dict[str, Any]] = None) -> bool:
        """
        Update post tracking information.
        
        Args:
            post_id: Post identifier
            site: Site name
            activity_score: New activity score
            next_update: When to update next
            metadata: Optional metadata update
            
        Returns:
            True if updated successfully
        """
        now = datetime.now(timezone.utc)
        metadata_json = json.dumps(metadata) if metadata else None
        
        try:
            with sqlite3.connect(self.db_path) as conn:
                if metadata_json:
                    conn.execute("""
                        UPDATE tracked_posts 
                        SET last_updated = ?, next_update = ?, activity_score = ?, metadata = ?
                        WHERE post_id = ? AND site = ?
                    """, (now, next_update, activity_score, metadata_json, post_id, site))
                else:
                    conn.execute("""
                        UPDATE tracked_posts 
                        SET last_updated = ?, next_update = ?, activity_score = ?
                        WHERE post_id = ? AND site = ?
                    """, (now, next_update, activity_score, post_id, site))
                
                conn.commit()
                return True
        except Exception as e:
            self.logger.error(f"Failed to update post {site}:{post_id}: {e}")
            return False
    
    def update_post_with_score_tracking(self, post_id: str, site: str, current_score: int, 
                                       activity_score: float, next_update: datetime,
                                       metadata: Optional[Dict[str, Any]] = None) -> bool:
        """
        Update post with score tracking for activity-based retirement.
        
        Args:
            post_id: Post identifier
            site: Site name
            current_score: Current post score
            activity_score: New activity score
            next_update: When to update next
            metadata: Optional metadata update
            
        Returns:
            True if updated successfully
        """
        now = datetime.now(timezone.utc)
        metadata_json = json.dumps(metadata) if metadata else None
        
        try:
            with sqlite3.connect(self.db_path) as conn:
                # First get the previous score
                cursor = conn.execute("""
                    SELECT previous_score, last_score_increase_time 
                    FROM tracked_posts 
                    WHERE post_id = ? AND site = ?
                """, (post_id, site))
                
                row = cursor.fetchone()
                if row:
                    previous_score = row[0] or 0
                    last_score_increase_time = row[1]
                    
                    # Check if score increased
                    if current_score > previous_score:
                        last_score_increase_time = now
                    
                    # Update with new values
                    if metadata_json:
                        conn.execute("""
                            UPDATE tracked_posts 
                            SET last_updated = ?, next_update = ?, activity_score = ?, 
                                previous_score = ?, last_score_increase_time = ?, metadata = ?
                            WHERE post_id = ? AND site = ?
                        """, (now, next_update, activity_score, current_score, 
                              last_score_increase_time, metadata_json, post_id, site))
                    else:
                        conn.execute("""
                            UPDATE tracked_posts 
                            SET last_updated = ?, next_update = ?, activity_score = ?,
                                previous_score = ?, last_score_increase_time = ?
                            WHERE post_id = ? AND site = ?
                        """, (now, next_update, activity_score, current_score, 
                              last_score_increase_time, post_id, site))
                    
                    conn.commit()
                    return True
                else:
                    self.logger.error(f"Post {site}:{post_id} not found for update")
                    return False
                    
        except Exception as e:
            self.logger.error(f"Failed to update post {site}:{post_id}: {e}")
            return False
    
    def retire_post(self, post_id: str, site: str) -> bool:
        """
        Mark a post as retired (no longer actively tracked).
        
        Args:
            post_id: Post identifier
            site: Site name
            
        Returns:
            True if retired successfully
        """
        try:
            with sqlite3.connect(self.db_path) as conn:
                conn.execute("""
                    UPDATE tracked_posts 
                    SET status = 'retired', last_updated = ?
                    WHERE post_id = ? AND site = ?
                """, (datetime.utcnow(), post_id, site))
                conn.commit()
                self.logger.info(f"Retired post {site}:{post_id}")
                return True
        except Exception as e:
            self.logger.error(f"Failed to retire post {site}:{post_id}: {e}")
            return False
    
    def get_posts_for_cleanup(self, max_age_days: int, 
                             min_activity_threshold: float = 0.1) -> List[TrackedPost]:
        """
        Get posts that should be cleaned up (retired).
        
        Args:
            max_age_days: Maximum age in days
            min_activity_threshold: Minimum activity score threshold
            
        Returns:
            List of posts that should be retired
        """
        cutoff_date = datetime.now(timezone.utc) - timedelta(days=max_age_days)
        
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute("""
                SELECT post_id, site, url, discovered_at, last_updated, next_update,
                       status, activity_score, last_score_increase_time, previous_score, metadata
                FROM tracked_posts
                WHERE status = 'active' 
                  AND discovered_at < ?
                  AND activity_score < ?
            """, (cutoff_date, min_activity_threshold))
            
            posts = []
            for row in cursor:
                metadata = json.loads(row['metadata']) if row['metadata'] else {}
                
                # Handle optional datetime fields
                last_score_increase_time = None
                if row['last_score_increase_time']:
                    last_score_increase_time = datetime.fromisoformat(row['last_score_increase_time'])
                
                post = TrackedPost(
                    post_id=row['post_id'],
                    site=row['site'],
                    url=row['url'],
                    discovered_at=datetime.fromisoformat(row['discovered_at']),
                    last_updated=datetime.fromisoformat(row['last_updated']),
                    next_update=datetime.fromisoformat(row['next_update']),
                    status=row['status'],
                    activity_score=row['activity_score'],
                    last_score_increase_time=last_score_increase_time,
                    previous_score=row['previous_score'] or 0,
                    metadata=metadata
                )
                posts.append(post)
            
            return posts
    
    def get_posts_for_inactivity_retirement(self, inactivity_hours: int = 24) -> List[TrackedPost]:
        """
        Get posts that should be retired due to inactivity (no score increases).
        
        Args:
            inactivity_hours: Hours without score increase to trigger retirement
            
        Returns:
            List of posts that should be retired due to inactivity
        """
        cutoff_time = datetime.now(timezone.utc) - timedelta(hours=inactivity_hours)
        
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute("""
                SELECT post_id, site, url, discovered_at, last_updated, next_update,
                       status, activity_score, last_score_increase_time, previous_score, metadata
                FROM tracked_posts
                WHERE status = 'active' 
                  AND last_score_increase_time IS NOT NULL
                  AND last_score_increase_time < ?
            """, (cutoff_time,))
            
            posts = []
            for row in cursor:
                metadata = json.loads(row['metadata']) if row['metadata'] else {}
                
                # Handle optional datetime fields
                last_score_increase_time = None
                if row['last_score_increase_time']:
                    last_score_increase_time = datetime.fromisoformat(row['last_score_increase_time'])
                
                post = TrackedPost(
                    post_id=row['post_id'],
                    site=row['site'],
                    url=row['url'],
                    discovered_at=datetime.fromisoformat(row['discovered_at']),
                    last_updated=datetime.fromisoformat(row['last_updated']),
                    next_update=datetime.fromisoformat(row['next_update']),
                    status=row['status'],
                    activity_score=row['activity_score'],
                    last_score_increase_time=last_score_increase_time,
                    previous_score=row['previous_score'] or 0,
                    metadata=metadata
                )
                posts.append(post)
            
            return posts
    
    def get_stats(self) -> Dict[str, Any]:
        """
        Get tracking statistics.
        
        Returns:
            Dictionary with tracking statistics
        """
        with sqlite3.connect(self.db_path) as conn:
            cursor = conn.execute("""
                SELECT 
                    site,
                    status,
                    COUNT(*) as count
                FROM tracked_posts
                GROUP BY site, status
            """)
            
            stats = {}
            for row in cursor:
                site = row[0]
                status = row[1]
                count = row[2]
                
                if site not in stats:
                    stats[site] = {}
                stats[site][status] = count
            
            # Get total counts
            cursor = conn.execute("""
                SELECT 
                    COUNT(*) as total,
                    COUNT(CASE WHEN status = 'active' THEN 1 END) as active,
                    COUNT(CASE WHEN status = 'retired' THEN 1 END) as retired
                FROM tracked_posts
            """)
            
            row = cursor.fetchone()
            stats['total'] = {
                'total': row[0],
                'active': row[1],
                'retired': row[2]
            }
            
            return stats
    
    def update_site_metadata(self, site: str, last_discovery: Optional[datetime] = None,
                           last_cleanup: Optional[datetime] = None,
                           metadata: Optional[Dict[str, Any]] = None):
        """
        Update site-level metadata.
        
        Args:
            site: Site name
            last_discovery: Last discovery run timestamp
            last_cleanup: Last cleanup run timestamp
            metadata: Additional metadata
        """
        now = datetime.now(timezone.utc)
        metadata_json = json.dumps(metadata) if metadata else None
        
        with sqlite3.connect(self.db_path) as conn:
            conn.execute("""
                INSERT OR REPLACE INTO site_metadata
                (site, last_discovery, last_cleanup, metadata)
                VALUES (?, ?, ?, ?)
            """, (site, last_discovery or now, last_cleanup, metadata_json))
            conn.commit()
    
    def get_site_metadata(self, site: str) -> Optional[Dict[str, Any]]:
        """
        Get site-level metadata.
        
        Args:
            site: Site name
            
        Returns:
            Site metadata dictionary or None
        """
        with sqlite3.connect(self.db_path) as conn:
            conn.row_factory = sqlite3.Row
            cursor = conn.execute("""
                SELECT last_discovery, last_cleanup, metadata
                FROM site_metadata
                WHERE site = ?
            """, (site,))
            
            row = cursor.fetchone()
            if row:
                metadata = json.loads(row['metadata']) if row['metadata'] else {}
                return {
                    'last_discovery': datetime.fromisoformat(row['last_discovery']) if row['last_discovery'] else None,
                    'last_cleanup': datetime.fromisoformat(row['last_cleanup']) if row['last_cleanup'] else None,
                    'metadata': metadata
                }
            
            return None
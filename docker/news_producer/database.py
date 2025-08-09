"""
Database models and connection for News Producer.
Reads cached data instead of making API calls.
"""

import os
from datetime import datetime, date
from decimal import Decimal
from typing import List, Optional, Dict, Any
from sqlalchemy import create_engine, Column, Integer, String, Numeric, Date, DateTime, Boolean, Text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session
from sqlalchemy.sql import func
import logging

logger = logging.getLogger(__name__)

Base = declarative_base()

class NewsCache(Base):
    __tablename__ = 'news_cache'
    
    id = Column(Integer, primary_key=True)
    title = Column(Text, nullable=False)
    url = Column(Text, nullable=False, unique=True)
    time_published = Column(DateTime(timezone=True))
    summary = Column(Text)
    overall_sentiment_score = Column(Numeric(4, 3))
    overall_sentiment_label = Column(String(20))
    btc_sentiment_score = Column(Numeric(4, 3))
    btc_sentiment_label = Column(String(20))
    api_fetched_at = Column(DateTime(timezone=True), default=func.now())
    created_at = Column(DateTime(timezone=True), default=func.now())
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'title': self.title,
            'url': self.url,
            'time_published': self.time_published.strftime('%Y%m%dT%H%M%S') if self.time_published else '',
            'summary': self.summary or '',
            'overall_sentiment_score': float(self.overall_sentiment_score) if self.overall_sentiment_score else 0,
            'overall_sentiment_label': self.overall_sentiment_label or 'Neutral',
            'btc_sentiment_score': float(self.btc_sentiment_score) if self.btc_sentiment_score else 0,
            'btc_sentiment_label': self.btc_sentiment_label or 'Neutral',
            'produced_at': datetime.utcnow().isoformat()
        }

class DatabaseManager:
    def __init__(self):
        self.db_url = self._get_database_url()
        self.engine = create_engine(self.db_url)
        self.SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=self.engine)
        
    def _get_database_url(self) -> str:
        """Build database URL from environment variables"""
        host = os.getenv('POSTGRES_HOST', 'postgres')
        port = os.getenv('POSTGRES_PORT', '5432')
        db = os.getenv('POSTGRES_DB', 'postgres')
        user = os.getenv('POSTGRES_USER', 'btc_app')
        password = os.getenv('POSTGRES_PASSWORD', 'btc_secure_password_2024')
        
        return f"postgresql://{user}:{password}@{host}:{port}/{db}"
    
    def get_session(self) -> Session:
        """Get database session"""
        return self.SessionLocal()
    
    def get_recent_news(self, session: Session, limit: int = 50) -> List[Dict[str, Any]]:
        """Get recent news articles"""
        try:
            recent_news = session.query(NewsCache).order_by(NewsCache.time_published.desc()).limit(limit).all()
            return [article.to_dict() for article in recent_news]
        except Exception as e:
            logger.error(f"Error getting recent news: {e}")
            return []
"""
Database models and connection for BTC Price Sentiment caching system.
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

class BTCPriceCache(Base):
    __tablename__ = 'btc_price_cache'
    
    id = Column(Integer, primary_key=True)
    date = Column(Date, nullable=False, unique=True)
    open_price = Column(Numeric(12, 2), nullable=False)
    high_price = Column(Numeric(12, 2), nullable=False)
    low_price = Column(Numeric(12, 2), nullable=False)  
    close_price = Column(Numeric(12, 2), nullable=False)
    volume = Column(Numeric(15, 2), nullable=False)
    market_cap = Column(Numeric(20, 2))
    api_fetched_at = Column(DateTime(timezone=True), default=func.now())
    created_at = Column(DateTime(timezone=True), default=func.now())
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            'date': self.date.isoformat(),
            'open': float(self.open_price),
            'high': float(self.high_price),
            'low': float(self.low_price),
            'close': float(self.close_price),
            'volume': float(self.volume),
            'market_cap': float(self.market_cap) if self.market_cap else 0,
            'produced_at': datetime.utcnow().isoformat()
        }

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

class APIFetchLog(Base):
    __tablename__ = 'api_fetch_log'
    
    id = Column(Integer, primary_key=True)
    endpoint = Column(String(50), nullable=False)
    fetch_time = Column(DateTime(timezone=True), default=func.now())
    success = Column(Boolean, nullable=False, default=True)
    error_message = Column(Text)
    records_fetched = Column(Integer, default=0)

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
    
    def create_tables(self):
        """Create all tables"""
        Base.metadata.create_all(bind=self.engine)
        logger.info("Database tables created successfully")
    
    def store_btc_price(self, session: Session, price_data: Dict[str, Any]) -> bool:
        """Store BTC price data in cache"""
        try:
            # Parse date from the data
            price_date = datetime.strptime(price_data['date'], '%Y-%m-%d').date()
            
            # Check if data for this date already exists
            existing = session.query(BTCPriceCache).filter(BTCPriceCache.date == price_date).first()
            if existing:
                # Update existing record
                existing.open_price = Decimal(str(price_data['open']))
                existing.high_price = Decimal(str(price_data['high']))
                existing.low_price = Decimal(str(price_data['low']))
                existing.close_price = Decimal(str(price_data['close']))
                existing.volume = Decimal(str(price_data['volume']))
                existing.market_cap = Decimal(str(price_data['market_cap']))
                existing.api_fetched_at = func.now()
                logger.info(f"Updated BTC price data for {price_date}")
            else:
                # Create new record
                btc_record = BTCPriceCache(
                    date=price_date,
                    open_price=Decimal(str(price_data['open'])),
                    high_price=Decimal(str(price_data['high'])),
                    low_price=Decimal(str(price_data['low'])),
                    close_price=Decimal(str(price_data['close'])),
                    volume=Decimal(str(price_data['volume'])),
                    market_cap=Decimal(str(price_data['market_cap']))
                )
                session.add(btc_record)
                logger.info(f"Stored new BTC price data for {price_date}")
            
            session.commit()
            return True
            
        except Exception as e:
            logger.error(f"Error storing BTC price data: {e}")
            session.rollback()
            return False
    
    def store_news_articles(self, session: Session, articles: List[Dict[str, Any]]) -> int:
        """Store news articles in cache, returns number of new articles stored"""
        stored_count = 0
        try:
            for article in articles:
                # Check if article already exists
                existing = session.query(NewsCache).filter(NewsCache.url == article['url']).first()
                if not existing:
                    # Parse time_published
                    time_published = None
                    if article.get('time_published'):
                        try:
                            time_published = datetime.strptime(article['time_published'], '%Y%m%dT%H%M%S')
                        except ValueError:
                            try:
                                time_published = datetime.fromisoformat(article['time_published'].replace('Z', '+00:00'))
                            except ValueError:
                                logger.warning(f"Could not parse time_published: {article['time_published']}")
                    
                    news_record = NewsCache(
                        title=article['title'],
                        url=article['url'],
                        time_published=time_published,
                        summary=article.get('summary', ''),
                        overall_sentiment_score=Decimal(str(article.get('overall_sentiment_score', 0))),
                        overall_sentiment_label=article.get('overall_sentiment_label', 'Neutral'),
                        btc_sentiment_score=Decimal(str(article.get('btc_sentiment_score', 0))),
                        btc_sentiment_label=article.get('btc_sentiment_label', 'Neutral')
                    )
                    session.add(news_record)
                    stored_count += 1
            
            session.commit()
            logger.info(f"Stored {stored_count} new news articles")
            return stored_count
            
        except Exception as e:
            logger.error(f"Error storing news articles: {e}")
            session.rollback()
            return 0
    
    def get_latest_btc_price(self, session: Session) -> Optional[Dict[str, Any]]:
        """Get the most recent BTC price data"""
        try:
            latest = session.query(BTCPriceCache).order_by(BTCPriceCache.date.desc()).first()
            return latest.to_dict() if latest else None
        except Exception as e:
            logger.error(f"Error getting latest BTC price: {e}")
            return None
    
    def get_recent_news(self, session: Session, limit: int = 50) -> List[Dict[str, Any]]:
        """Get recent news articles"""
        try:
            recent_news = session.query(NewsCache).order_by(NewsCache.time_published.desc()).limit(limit).all()
            return [article.to_dict() for article in recent_news]
        except Exception as e:
            logger.error(f"Error getting recent news: {e}")
            return []
    
    def log_api_fetch(self, session: Session, endpoint: str, success: bool, records_fetched: int = 0, error_message: str = None):
        """Log API fetch attempt"""
        try:
            log_entry = APIFetchLog(
                endpoint=endpoint,
                success=success,
                records_fetched=records_fetched,
                error_message=error_message
            )
            session.add(log_entry)
            session.commit()
        except Exception as e:
            logger.error(f"Error logging API fetch: {e}")
            session.rollback()
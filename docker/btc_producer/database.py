"""
Database models and connection for BTC Producer.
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
    
    def get_latest_btc_price(self, session: Session) -> Optional[Dict[str, Any]]:
        """Get the most recent BTC price data"""
        try:
            latest = session.query(BTCPriceCache).order_by(BTCPriceCache.date.desc()).first()
            return latest.to_dict() if latest else None
        except Exception as e:
            logger.error(f"Error getting latest BTC price: {e}")
            return None
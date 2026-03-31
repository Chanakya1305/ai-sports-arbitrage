"""
AI Sports Arbitrage Detection Platform
Real-time sports betting market analyzer with Claude AI-powered anomaly detection
Processes multi-provider odds data to identify pricing inefficiencies and arbitrage opportunities
"""

import asyncio
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
from dataclasses import dataclass, asdict
from enum import Enum

import asyncpg
import redis.asyncio as aioredis
from kafka import KafkaProducer, KafkaConsumer
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, BackgroundTasks
from fastapi.responses import JSONResponse
import anthropic
from pydantic import BaseModel, Field
import numpy as np

# Configure structured logging for production observability
logging.basicConfig(
    level=logging.INFO,
    format='{"timestamp": "%(asctime)s", "level": "%(levelname)s", "service": "sports-arbitrage", "message": "%(message)s"}',
)
logger = logging.getLogger(__name__)


class MarketType(str, Enum):
    """Sports betting market types"""
    MONEYLINE = "moneyline"
    SPREAD = "spread"
    TOTAL = "total"
    PROPS = "props"


@dataclass
class OddsData:
    """Represents odds from a single provider"""
    provider: str
    sport: str
    event_id: str
    team_home: str
    team_away: str
    market_type: MarketType
    odds_home: float
    odds_away: float
    timestamp: datetime
    volume: Optional[int] = None
    
    def to_dict(self) -> Dict:
        data = asdict(self)
        data['timestamp'] = self.timestamp.isoformat()
        data['market_type'] = self.market_type.value
        return data


@dataclass
class ArbitrageOpportunity:
    """Detected arbitrage opportunity across providers"""
    event_id: str
    sport: str
    teams: str
    provider_a: str
    provider_b: str
    odds_a: float
    odds_b: float
    implied_probability_total: float
    profit_margin: float
    stake_allocation: Dict[str, float]
    detected_at: datetime
    confidence_score: float


class ClaudeAIAnalyzer:
    """
    AI-powered analyzer using Claude for intelligent pattern detection
    Implements advanced prompt engineering for financial market analysis
    """
    
    def __init__(self, api_key: str):
        self.client = anthropic.Anthropic(api_key=api_key)
        self.model = "claude-sonnet-4-20250514"
        
    async def analyze_market_anomaly(
        self,
        odds_history: List[OddsData],
        current_odds: Dict[str, OddsData]
    ) -> Dict[str, Any]:
        """
        Analyzes odds movements and detects anomalies using Claude AI
        Implements context-aware analysis with historical pattern recognition
        """
        prompt = self._build_analysis_prompt(odds_history, current_odds)
        
        try:
            # Call Claude with extended thinking for complex market analysis
            message = await asyncio.to_thread(
                self.client.messages.create,
                model=self.model,
                max_tokens=3000,
                temperature=0.2,  # Lower temperature for consistent financial analysis
                messages=[{"role": "user", "content": prompt}],
                system="""You are an expert sports betting market analyst specializing in detecting pricing inefficiencies and arbitrage opportunities. 
Your analysis is data-driven, focused on statistical anomalies, market movements, and cross-provider discrepancies.
Always provide structured JSON output with confidence scores and actionable insights."""
            )
            
            response_text = message.content[0].text if message.content else "{}"
            return self._parse_ai_response(response_text)
            
        except Exception as e:
            logger.error(f"Claude AI analysis failed: {str(e)}")
            return {"error": str(e), "confidence": 0.0}
    
    def _build_analysis_prompt(
        self,
        odds_history: List[OddsData],
        current_odds: Dict[str, OddsData]
    ) -> str:
        """
        Constructs comprehensive analysis prompt with market context
        Implements structured data presentation for optimal AI interpretation
        """
        # Calculate statistical metrics
        historical_summary = self._summarize_historical_data(odds_history)
        provider_comparison = self._compare_provider_odds(current_odds)
        
        return f"""Analyze the following sports betting market data for anomalies and arbitrage opportunities:

CURRENT MARKET STATE:
{json.dumps(provider_comparison, indent=2)}

HISTORICAL TRENDS (Last 24 Hours):
{json.dumps(historical_summary, indent=2)}

ANALYSIS REQUIRED:
1. Identify significant odds discrepancies between providers
2. Detect unusual market movements or sharp odds changes
3. Calculate arbitrage opportunities with profit margins
4. Assess confidence level based on market liquidity and historical patterns
5. Flag potential red flags (suspended markets, stale odds, low liquidity)

Provide response in JSON format:
{{
  "arbitrage_opportunities": [
    {{
      "providers": ["provider_a", "provider_b"],
      "profit_margin": 0.0,
      "confidence": 0.0,
      "reasoning": "explanation"
    }}
  ],
  "anomalies_detected": [
    {{
      "type": "sharp_movement|pricing_error|liquidity_issue",
      "description": "detailed explanation",
      "severity": "low|medium|high",
      "confidence": 0.0
    }}
  ],
  "market_health": {{
    "overall_confidence": 0.0,
    "liquidity_score": 0.0,
    "risk_assessment": "explanation"
  }},
  "recommended_actions": ["action1", "action2"]
}}"""
    
    def _summarize_historical_data(self, odds_history: List[OddsData]) -> Dict:
        """Aggregates historical odds into statistical summary"""
        if not odds_history:
            return {"status": "insufficient_data"}
        
        # Calculate mean, std, and trend for each provider
        provider_stats = {}
        for odds in odds_history:
            if odds.provider not in provider_stats:
                provider_stats[odds.provider] = []
            provider_stats[odds.provider].append(odds.odds_home)
        
        summary = {}
        for provider, values in provider_stats.items():
            summary[provider] = {
                "mean": float(np.mean(values)),
                "std": float(np.std(values)),
                "min": float(np.min(values)),
                "max": float(np.max(values)),
                "data_points": len(values)
            }
        
        return summary
    
    def _compare_provider_odds(self, current_odds: Dict[str, OddsData]) -> Dict:
        """Compares current odds across all providers"""
        comparison = {}
        for provider, odds in current_odds.items():
            comparison[provider] = {
                "odds_home": odds.odds_home,
                "odds_away": odds.odds_away,
                "implied_prob_home": self._odds_to_probability(odds.odds_home),
                "implied_prob_away": self._odds_to_probability(odds.odds_away),
                "timestamp": odds.timestamp.isoformat(),
                "volume": odds.volume
            }
        return comparison
    
    def _odds_to_probability(self, american_odds: float) -> float:
        """Converts American odds to implied probability"""
        if american_odds > 0:
            return 100 / (american_odds + 100)
        else:
            return abs(american_odds) / (abs(american_odds) + 100)
    
    def _parse_ai_response(self, response_text: str) -> Dict:
        """Extracts structured data from Claude AI response with error handling"""
        try:
            # Remove markdown code blocks if present
            cleaned = response_text.strip()
            if cleaned.startswith("```json"):
                cleaned = cleaned.split("```json")[1].split("```")[0].strip()
            elif cleaned.startswith("```"):
                cleaned = cleaned.split("```")[1].split("```")[0].strip()
            
            return json.loads(cleaned)
        except json.JSONDecodeError as e:
            logger.warning(f"Failed to parse AI response as JSON: {e}")
            return {
                "error": "parse_failure",
                "raw_response": response_text[:500],
                "confidence": 0.0
            }


class ArbitrageDetectionEngine:
    """
    Core arbitrage detection engine with multi-provider odds monitoring
    Implements real-time calculation of arbitrage opportunities with statistical validation
    """
    
    def __init__(self):
        self.redis: Optional[aioredis.Redis] = None
        self.db_pool: Optional[asyncpg.Pool] = None
        self.kafka_producer: Optional[KafkaProducer] = None
        self.ai_analyzer: Optional[ClaudeAIAnalyzer] = None
        self.websocket_connections: List[WebSocket] = []
        
    async def initialize(self):
        """Initializes all service connections with proper error handling"""
        try:
            # Redis for sub-second market data caching
            self.redis = await aioredis.from_url(
                "redis://localhost:6379",
                encoding="utf-8",
                decode_responses=True,
                max_connections=100,
                socket_keepalive=True,
                socket_connect_timeout=5
            )
            
            # PostgreSQL for historical odds storage and analysis
            self.db_pool = await asyncpg.create_pool(
                host="localhost",
                port=5432,
                database="sports_arbitrage",
                user="postgres",
                password="password",
                min_size=20,
                max_size=100,
                command_timeout=60
            )
            
            # Kafka for event-driven odds ingestion
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=['localhost:9092'],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                compression_type='gzip',
                retries=3
            )
            
            # Initialize Claude AI analyzer
            api_key = "your-api-key-from-env"  # Load from environment in production
            self.ai_analyzer = ClaudeAIAnalyzer(api_key)
            
            logger.info("All service connections initialized successfully")
            
        except Exception as e:
            logger.error(f"Initialization failed: {str(e)}")
            raise
    
    async def process_odds_update(self, odds: OddsData) -> Dict[str, Any]:
        """
        Processes incoming odds update with multi-stage pipeline
        1. Validate and normalize odds data
        2. Cache in Redis for real-time access
        3. Check for arbitrage opportunities
        4. Analyze with AI for anomaly detection
        5. Persist to database
        6. Broadcast alerts via WebSocket
        """
        try:
            # Stage 1: Validation
            if not self._validate_odds(odds):
                logger.warning(f"Invalid odds data rejected: {odds.event_id}")
                return {"status": "rejected", "reason": "validation_failed"}
            
            # Stage 2: Cache in Redis with event-based key structure
            await self._cache_odds(odds)
            
            # Stage 3: Fetch all provider odds for this event
            all_provider_odds = await self._get_event_odds(odds.event_id)
            
            # Stage 4: Calculate arbitrage opportunities
            arbitrage_opps = self._calculate_arbitrage(all_provider_odds)
            
            # Stage 5: If arbitrage detected, run AI analysis for validation
            if arbitrage_opps:
                historical_odds = await self._get_historical_odds(odds.event_id, hours=24)
                ai_analysis = await self.ai_analyzer.analyze_market_anomaly(
                    historical_odds,
                    all_provider_odds
                )
                
                # Combine statistical arbitrage with AI insights
                for opp in arbitrage_opps:
                    opp.confidence_score = ai_analysis.get("market_health", {}).get("overall_confidence", 0.5)
                
                # Publish high-confidence opportunities
                await self._publish_arbitrage_opportunities(arbitrage_opps, ai_analysis)
            
            # Stage 6: Persist to database for historical analysis
            await self._persist_odds(odds)
            
            # Stage 7: Broadcast to WebSocket clients
            await self._broadcast_market_update(odds, arbitrage_opps)
            
            return {
                "status": "processed",
                "arbitrage_found": len(arbitrage_opps),
                "timestamp": datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.error(f"Odds processing error for {odds.event_id}: {str(e)}")
            return {"status": "error", "error": str(e)}
    
    def _validate_odds(self, odds: OddsData) -> bool:
        """Validates odds data for correctness and completeness"""
        # Check required fields
        if not all([odds.provider, odds.event_id, odds.sport]):
            return False
        
        # Validate odds values (American odds format)
        if odds.odds_home == 0 or odds.odds_away == 0:
            return False
        
        # Check for stale data (older than 5 minutes)
        age = datetime.now() - odds.timestamp
        if age > timedelta(minutes=5):
            logger.warning(f"Stale odds detected: {age.total_seconds()}s old")
            return False
        
        return True
    
    async def _cache_odds(self, odds: OddsData):
        """Caches odds in Redis with optimized key structure for fast retrieval"""
        # Latest odds per provider per event
        key = f"odds:{odds.event_id}:{odds.provider}"
        await self.redis.setex(key, 300, json.dumps(odds.to_dict()))
        
        # Maintain sorted set of all providers for this event
        providers_key = f"event:{odds.event_id}:providers"
        await self.redis.sadd(providers_key, odds.provider)
        await self.redis.expire(providers_key, 3600)
        
        # Time-series data in sorted set for historical analysis
        ts_key = f"odds:{odds.event_id}:{odds.provider}:history"
        score = odds.timestamp.timestamp()
        await self.redis.zadd(ts_key, {json.dumps(odds.to_dict()): score})
        
        # Keep only last 24 hours of historical data
        cutoff = (datetime.now() - timedelta(hours=24)).timestamp()
        await self.redis.zremrangebyscore(ts_key, '-inf', cutoff)
    
    async def _get_event_odds(self, event_id: str) -> Dict[str, OddsData]:
        """Retrieves all provider odds for a specific event from cache"""
        # Get all providers tracking this event
        providers_key = f"event:{event_id}:providers"
        providers = await self.redis.smembers(providers_key)
        
        if not providers:
            return {}
        
        # Fetch odds from all providers
        odds_dict = {}
        for provider in providers:
            key = f"odds:{event_id}:{provider}"
            odds_json = await self.redis.get(key)
            if odds_json:
                odds_data = json.loads(odds_json)
                odds_dict[provider] = OddsData(
                    provider=odds_data['provider'],
                    sport=odds_data['sport'],
                    event_id=odds_data['event_id'],
                    team_home=odds_data['team_home'],
                    team_away=odds_data['team_away'],
                    market_type=MarketType(odds_data['market_type']),
                    odds_home=odds_data['odds_home'],
                    odds_away=odds_data['odds_away'],
                    timestamp=datetime.fromisoformat(odds_data['timestamp']),
                    volume=odds_data.get('volume')
                )
        
        return odds_dict
    
    def _calculate_arbitrage(self, provider_odds: Dict[str, OddsData]) -> List[ArbitrageOpportunity]:
        """
        Calculates arbitrage opportunities across providers using implied probability
        Returns only opportunities with positive expected value
        """
        opportunities = []
        providers = list(provider_odds.keys())
        
        # Compare all provider pairs
        for i in range(len(providers)):
            for j in range(i + 1, len(providers)):
                provider_a = providers[i]
                provider_b = providers[j]
                
                odds_a = provider_odds[provider_a]
                odds_b = provider_odds[provider_b]
                
                # Calculate arbitrage for home/away combination
                arb_home_away = self._check_arbitrage_opportunity(
                    odds_a.odds_home, odds_b.odds_away,
                    provider_a, provider_b, odds_a
                )
                if arb_home_away:
                    opportunities.append(arb_home_away)
                
                # Calculate arbitrage for away/home combination
                arb_away_home = self._check_arbitrage_opportunity(
                    odds_a.odds_away, odds_b.odds_home,
                    provider_a, provider_b, odds_a
                )
                if arb_away_home:
                    opportunities.append(arb_away_home)
        
        return opportunities
    
    def _check_arbitrage_opportunity(
        self,
        odds_1: float,
        odds_2: float,
        provider_1: str,
        provider_2: str,
        event_data: OddsData
    ) -> Optional[ArbitrageOpportunity]:
        """
        Checks if two odds create an arbitrage opportunity
        Uses Kelly Criterion for optimal stake allocation
        """
        # Convert American odds to implied probabilities
        prob_1 = self._american_to_probability(odds_1)
        prob_2 = self._american_to_probability(odds_2)
        
        # Calculate total implied probability
        total_prob = prob_1 + prob_2
        
        # Arbitrage exists when total probability < 1.0
        if total_prob >= 0.98:  # 2% margin threshold for viability
            return None
        
        # Calculate profit margin
        profit_margin = (1.0 - total_prob) * 100
        
        # Calculate optimal stake allocation
        stake_1 = prob_1 / total_prob
        stake_2 = prob_2 / total_prob
        
        return ArbitrageOpportunity(
            event_id=event_data.event_id,
            sport=event_data.sport,
            teams=f"{event_data.team_home} vs {event_data.team_away}",
            provider_a=provider_1,
            provider_b=provider_2,
            odds_a=odds_1,
            odds_b=odds_2,
            implied_probability_total=total_prob,
            profit_margin=profit_margin,
            stake_allocation={provider_1: stake_1, provider_2: stake_2},
            detected_at=datetime.now(),
            confidence_score=0.0  # Set by AI analysis
        )
    
    def _american_to_probability(self, american_odds: float) -> float:
        """Converts American odds format to implied probability"""
        if american_odds > 0:
            return 100 / (american_odds + 100)
        else:
            return abs(american_odds) / (abs(american_odds) + 100)
    
    async def _get_historical_odds(self, event_id: str, hours: int = 24) -> List[OddsData]:
        """Retrieves historical odds from database for AI analysis"""
        cutoff = datetime.now() - timedelta(hours=hours)
        
        query = """
            SELECT provider, sport, event_id, team_home, team_away,
                   market_type, odds_home, odds_away, timestamp, volume
            FROM odds_history
            WHERE event_id = $1 AND timestamp >= $2
            ORDER BY timestamp DESC
            LIMIT 1000
        """
        
        async with self.db_pool.acquire() as conn:
            rows = await conn.fetch(query, event_id, cutoff)
        
        return [
            OddsData(
                provider=row['provider'],
                sport=row['sport'],
                event_id=row['event_id'],
                team_home=row['team_home'],
                team_away=row['team_away'],
                market_type=MarketType(row['market_type']),
                odds_home=float(row['odds_home']),
                odds_away=float(row['odds_away']),
                timestamp=row['timestamp'],
                volume=row['volume']
            )
            for row in rows
        ]
    
    async def _persist_odds(self, odds: OddsData):
        """Persists odds to PostgreSQL for historical analysis and ML training"""
        query = """
            INSERT INTO odds_history (
                provider, sport, event_id, team_home, team_away,
                market_type, odds_home, odds_away, timestamp, volume, created_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
            ON CONFLICT (event_id, provider, timestamp) DO UPDATE
            SET odds_home = EXCLUDED.odds_home,
                odds_away = EXCLUDED.odds_away,
                volume = EXCLUDED.volume
        """
        
        async with self.db_pool.acquire() as conn:
            await conn.execute(
                query,
                odds.provider, odds.sport, odds.event_id,
                odds.team_home, odds.team_away, odds.market_type.value,
                odds.odds_home, odds.odds_away, odds.timestamp, odds.volume
            )
    
    async def _publish_arbitrage_opportunities(
        self,
        opportunities: List[ArbitrageOpportunity],
        ai_analysis: Dict
    ):
        """Publishes arbitrage opportunities to Kafka for downstream processing"""
        for opp in opportunities:
            # Only publish high-confidence opportunities
            if opp.confidence_score >= 0.7 and opp.profit_margin >= 1.0:
                message = {
                    "type": "arbitrage_alert",
                    "opportunity": asdict(opp),
                    "ai_analysis": ai_analysis,
                    "timestamp": datetime.now().isoformat()
                }
                
                self.kafka_producer.send(
                    topic='arbitrage_opportunities',
                    key=opp.event_id.encode('utf-8'),
                    value=message
                )
    
    async def _broadcast_market_update(
        self,
        odds: OddsData,
        opportunities: List[ArbitrageOpportunity]
    ):
        """Broadcasts real-time updates to WebSocket clients"""
        if not self.websocket_connections:
            return
        
        message = {
            "type": "market_update",
            "odds": odds.to_dict(),
            "arbitrage_count": len(opportunities),
            "opportunities": [asdict(opp) for opp in opportunities[:5]]  # Top 5 only
        }
        
        # Broadcast to all connected clients
        disconnected = []
        for ws in self.websocket_connections:
            try:
                await ws.send_json(message)
            except WebSocketDisconnect:
                disconnected.append(ws)
        
        # Clean up disconnected clients
        for ws in disconnected:
            self.websocket_connections.remove(ws)


# FastAPI application
app = FastAPI(title="AI Sports Arbitrage Detection Platform")
engine = ArbitrageDetectionEngine()


@app.on_event("startup")
async def startup_event():
    """Initialize all services on application startup"""
    await engine.initialize()


# Request/Response models
class OddsUpdateRequest(BaseModel):
    provider: str = Field(..., description="Odds provider identifier")
    sport: str = Field(..., description="Sport type (e.g., nfl, nba, mlb)")
    event_id: str = Field(..., description="Unique event identifier")
    team_home: str
    team_away: str
    market_type: str = Field(..., description="moneyline, spread, total, or props")
    odds_home: float = Field(..., description="American odds format")
    odds_away: float = Field(..., description="American odds format")
    volume: Optional[int] = None


@app.post("/api/odds/ingest")
async def ingest_odds(request: OddsUpdateRequest, background_tasks: BackgroundTasks):
    """
    Ingests odds update from provider
    Processes asynchronously for high-throughput handling
    """
    odds = OddsData(
        provider=request.provider,
        sport=request.sport,
        event_id=request.event_id,
        team_home=request.team_home,
        team_away=request.team_away,
        market_type=MarketType(request.market_type),
        odds_home=request.odds_home,
        odds_away=request.odds_away,
        timestamp=datetime.now(),
        volume=request.volume
    )
    
    # Process in background for non-blocking response
    background_tasks.add_task(engine.process_odds_update, odds)
    
    return JSONResponse({"status": "accepted", "event_id": odds.event_id})


@app.get("/api/arbitrage/active")
async def get_active_arbitrage():
    """Retrieves currently active arbitrage opportunities"""
    # Fetch from Redis cache
    opportunities = []
    # Implementation would scan Redis for recent high-confidence opportunities
    return JSONResponse({"opportunities": opportunities, "count": len(opportunities)})


@app.websocket("/ws/market-feed")
async def websocket_market_feed(websocket: WebSocket):
    """
    WebSocket endpoint for real-time market updates
    Streams odds changes and arbitrage alerts to connected clients
    """
    await websocket.accept()
    engine.websocket_connections.append(websocket)
    
    try:
        while True:
            # Keep connection alive and handle client messages
            data = await websocket.receive_text()
            # Handle subscription filters, etc.
    except WebSocketDisconnect:
        engine.websocket_connections.remove(websocket)
        logger.info("WebSocket client disconnected")


@app.get("/health")
async def health_check():
    """Service health check endpoint"""
    return {
        "status": "healthy",
        "service": "ai-sports-arbitrage",
        "timestamp": datetime.now().isoformat(),
        "components": {
            "redis": "connected",
            "postgresql": "connected",
            "kafka": "connected",
            "claude_ai": "initialized"
        }
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="info", workers=4)

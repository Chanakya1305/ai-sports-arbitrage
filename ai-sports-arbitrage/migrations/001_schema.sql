-- AI Sports Arbitrage Detection Platform - Database Schema
-- Optimized for high-frequency odds ingestion and time-series analysis

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "timescaledb";

-- Odds history table with TimescaleDB for time-series optimization
CREATE TABLE odds_history (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    provider VARCHAR(100) NOT NULL,
    sport VARCHAR(50) NOT NULL,
    event_id VARCHAR(200) NOT NULL,
    team_home VARCHAR(255) NOT NULL,
    team_away VARCHAR(255) NOT NULL,
    market_type VARCHAR(50) NOT NULL CHECK (market_type IN ('moneyline', 'spread', 'total', 'props')),
    odds_home DECIMAL(10, 2) NOT NULL,
    odds_away DECIMAL(10, 2) NOT NULL,
    timestamp TIMESTAMPTZ NOT NULL,
    volume INTEGER,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(event_id, provider, timestamp)
);

-- Convert to TimescaleDB hypertable for optimized time-series queries
SELECT create_hypertable('odds_history', 'timestamp', if_not_exists => TRUE);

-- Composite index for event-based queries across providers
CREATE INDEX idx_odds_event_provider ON odds_history(event_id, provider, timestamp DESC);

-- Index for sport-specific analysis
CREATE INDEX idx_odds_sport_time ON odds_history(sport, timestamp DESC);

-- Covering index for arbitrage calculations
CREATE INDEX idx_odds_arbitrage_calc ON odds_history(event_id, timestamp DESC) 
    INCLUDE (provider, odds_home, odds_away);

-- Arbitrage opportunities table for storing detected opportunities
CREATE TABLE arbitrage_opportunities (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    event_id VARCHAR(200) NOT NULL,
    sport VARCHAR(50) NOT NULL,
    teams VARCHAR(500) NOT NULL,
    provider_a VARCHAR(100) NOT NULL,
    provider_b VARCHAR(100) NOT NULL,
    odds_a DECIMAL(10, 2) NOT NULL,
    odds_b DECIMAL(10, 2) NOT NULL,
    implied_probability_total DECIMAL(5, 4) NOT NULL,
    profit_margin DECIMAL(8, 4) NOT NULL,
    stake_allocation JSONB NOT NULL,
    confidence_score DECIMAL(3, 2) NOT NULL,
    ai_analysis JSONB,
    detected_at TIMESTAMPTZ DEFAULT NOW(),
    expires_at TIMESTAMPTZ,
    status VARCHAR(50) DEFAULT 'active' CHECK (status IN ('active', 'expired', 'executed', 'invalid'))
);

-- Index for active opportunities
CREATE INDEX idx_arb_active ON arbitrage_opportunities(detected_at DESC, status) 
    WHERE status = 'active';

-- Index for profit margin filtering
CREATE INDEX idx_arb_profit ON arbitrage_opportunities(profit_margin DESC) 
    WHERE status = 'active';

-- Events metadata table
CREATE TABLE events (
    event_id VARCHAR(200) PRIMARY KEY,
    sport VARCHAR(50) NOT NULL,
    league VARCHAR(100),
    team_home VARCHAR(255) NOT NULL,
    team_away VARCHAR(255) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    status VARCHAR(50) DEFAULT 'scheduled',
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_events_sport_time ON events(sport, event_time);
CREATE INDEX idx_events_status ON events(status, event_time);

-- AI analysis logs for tracking Claude AI performance
CREATE TABLE ai_analysis_logs (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    event_id VARCHAR(200),
    analysis_type VARCHAR(100) NOT NULL,
    input_data_summary JSONB,
    ai_response JSONB,
    confidence_score DECIMAL(3, 2),
    processing_time_ms INTEGER,
    model_version VARCHAR(100),
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_ai_logs_event ON ai_analysis_logs(event_id, created_at DESC);
CREATE INDEX idx_ai_logs_type ON ai_analysis_logs(analysis_type, created_at DESC);

-- Provider reliability tracking
CREATE TABLE provider_metrics (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    provider VARCHAR(100) NOT NULL,
    date DATE NOT NULL,
    total_updates INTEGER DEFAULT 0,
    stale_odds_count INTEGER DEFAULT 0,
    arbitrage_contributions INTEGER DEFAULT 0,
    average_odds_quality DECIMAL(3, 2),
    uptime_percentage DECIMAL(5, 2),
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE(provider, date)
);

CREATE INDEX idx_provider_metrics_date ON provider_metrics(date DESC, provider);

-- Materialized view for real-time arbitrage dashboard
CREATE MATERIALIZED VIEW arbitrage_dashboard AS
SELECT 
    sport,
    COUNT(*) as opportunity_count,
    AVG(profit_margin) as avg_profit_margin,
    MAX(profit_margin) as max_profit_margin,
    AVG(confidence_score) as avg_confidence,
    DATE_TRUNC('hour', detected_at) as hour
FROM arbitrage_opportunities
WHERE detected_at >= NOW() - INTERVAL '24 hours'
  AND status = 'active'
GROUP BY sport, DATE_TRUNC('hour', detected_at);

CREATE UNIQUE INDEX idx_arb_dashboard ON arbitrage_dashboard(sport, hour);

-- Continuous aggregate for hourly odds statistics (TimescaleDB feature)
CREATE MATERIALIZED VIEW odds_stats_hourly
WITH (timescaledb.continuous) AS
SELECT 
    time_bucket('1 hour', timestamp) as bucket,
    provider,
    sport,
    COUNT(*) as odds_count,
    AVG(odds_home) as avg_odds_home,
    AVG(odds_away) as avg_odds_away,
    STDDEV(odds_home) as stddev_odds_home
FROM odds_history
GROUP BY bucket, provider, sport;

-- Refresh policy for continuous aggregate
SELECT add_continuous_aggregate_policy('odds_stats_hourly',
    start_offset => INTERVAL '3 hours',
    end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour');

-- Function to auto-update updated_at timestamp
CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Trigger for events table
CREATE TRIGGER update_events_updated_at
    BEFORE UPDATE ON events
    FOR EACH ROW
    EXECUTE FUNCTION update_updated_at_column();

-- Function to calculate arbitrage profit for given odds
CREATE OR REPLACE FUNCTION calculate_arbitrage_profit(
    odds_a DECIMAL,
    odds_b DECIMAL
) RETURNS DECIMAL AS $$
DECLARE
    prob_a DECIMAL;
    prob_b DECIMAL;
    total_prob DECIMAL;
BEGIN
    -- Convert American odds to implied probability
    IF odds_a > 0 THEN
        prob_a := 100.0 / (odds_a + 100.0);
    ELSE
        prob_a := ABS(odds_a) / (ABS(odds_a) + 100.0);
    END IF;
    
    IF odds_b > 0 THEN
        prob_b := 100.0 / (odds_b + 100.0);
    ELSE
        prob_b := ABS(odds_b) / (ABS(odds_b) + 100.0);
    END IF;
    
    total_prob := prob_a + prob_b;
    
    -- Return profit margin percentage
    IF total_prob < 1.0 THEN
        RETURN (1.0 - total_prob) * 100.0;
    ELSE
        RETURN 0.0;
    END IF;
END;
$$ LANGUAGE plpgsql IMMUTABLE;

-- Sample events for testing
INSERT INTO events (event_id, sport, league, team_home, team_away, event_time, status) VALUES
    ('nfl_2024_01_15_chiefs_bills', 'nfl', 'NFL', 'Kansas City Chiefs', 'Buffalo Bills', NOW() + INTERVAL '2 days', 'scheduled'),
    ('nba_2024_01_15_lakers_celtics', 'nba', 'NBA', 'Los Angeles Lakers', 'Boston Celtics', NOW() + INTERVAL '1 day', 'scheduled'),
    ('mlb_2024_01_15_yankees_redsox', 'mlb', 'MLB', 'New York Yankees', 'Boston Red Sox', NOW() + INTERVAL '3 days', 'scheduled');

-- Sample odds data
INSERT INTO odds_history (provider, sport, event_id, team_home, team_away, market_type, odds_home, odds_away, timestamp, volume) VALUES
    ('DraftKings', 'nfl', 'nfl_2024_01_15_chiefs_bills', 'Kansas City Chiefs', 'Buffalo Bills', 'moneyline', -150, 130, NOW(), 125000),
    ('FanDuel', 'nfl', 'nfl_2024_01_15_chiefs_bills', 'Kansas City Chiefs', 'Buffalo Bills', 'moneyline', -145, 125, NOW(), 98000),
    ('BetMGM', 'nfl', 'nfl_2024_01_15_chiefs_bills', 'Kansas City Chiefs', 'Buffalo Bills', 'moneyline', -155, 135, NOW(), 87000);

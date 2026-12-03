-- Typed view over the silver ticks, for ad-hoc queries on recent ticks.
-- The marts are built from the candles, which are kept for good.
select
    symbol,
    exchange,
    sector,
    cast(ltp as double)         as ltp,
    cast(bid as double)         as bid,
    cast(ask as double)         as ask,
    cast(volume as bigint)      as volume,
    cast(spread as double)      as spread,
    cast(trade_value as double) as trade_value,
    side,
    event_time,
    seq,
    event_date,
    event_hour
from {{ source('market', 'silver_market_ticks') }}

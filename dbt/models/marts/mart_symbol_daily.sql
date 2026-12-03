-- One row per symbol per day, rolled up from the 1-minute candles.
with c as (
    select * from {{ ref('stg_ohlc_1min') }}
)
select
    event_date,
    symbol,
    exchange,
    sector,
    min_by(open, window_start)   as day_open,
    max(high)                    as day_high,
    min(low)                     as day_low,
    max_by(close, window_start)  as day_close,
    sum(volume)                  as day_volume,
    sum(turnover)                as day_turnover,
    sum(tick_count)              as day_ticks,
    avg(avg_spread)              as avg_spread,
    count(*)                     as minutes_traded
from c
group by event_date, symbol, exchange, sector

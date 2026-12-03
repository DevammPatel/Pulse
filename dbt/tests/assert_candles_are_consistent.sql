-- A candle's high is its highest price and its low the lowest, so open and
-- close must lie between them. Returns the candles that break this.
select *
from {{ ref('stg_ohlc_1min') }}
where high < low
   or open  not between low and high
   or close not between low and high
   or volume < 1
   or tick_count < 1

# Reading a BTCUSDT trading day

BTC is the base asset and USDT is the quote asset. A price of 60,000 means 60,000 USDT per BTC. A Spot execution records a completed exchange of the two assets. The dataset describes trades executed on Binance for this pair. It contains neither resting order-book depth nor activity on other venues. [Binance public Spot data](https://github.com/binance/binance-public-data)

Every trade has a buyer and a seller. For signed volume, the distinction is **who initiated the trade**. If the buyer was the maker, the buyer's order was already resting and the seller took that liquidity. The code counts the quantity as seller-initiated. If the buyer was the taker, it counts the quantity as buyer-initiated. Each execution contributes its quantity once to total volume.

## Worked example

Suppose these are the only executions on one UTC day, in time order.

| Trade | Price (USDT/BTC) | Quantity (BTC) | Quote quantity (USDT) | Buyer maker? | Initiating side |
|---|---:|---:|---:|---|---|
| 1 | 60,000 | 0.10 | 6,000 | false | Buy |
| 2 | 60,100 | 0.30 | 18,030 | true | Sell |
| 3 | 60,050 | 0.10 | 6,005 | false | Buy |

The Silver summary records three trades. Open is 60,000, high is 60,100, low is 60,000 and close is 60,050. The simple mean price is 60,050. Trading volume is 0.50 BTC, or 30,035 USDT. These are the same trades measured in two different units.

| Metric | Calculation | Interpretation |
|---|---|---|
| Daily VWAP | 30,035 USDT / 0.50 BTC = **60,070 USDT/BTC** | The largest execution was at 60,100, so it pulls the weighted price above the simple average. For a multi-day VWAP, divide summed quote volume by summed BTC volume. |
| Daily signed volume | 0.20 buyer-initiated BTC − 0.30 seller-initiated BTC = **−0.10 BTC** | Sellers initiated more volume, even though buyers initiated more trades. |
| Volume imbalance | 100 × (−0.10 / 0.50) = **−20%** | Signed flow as a fraction of all BTC traded that day. |
| CVD | Previous CVD + daily signed BTC volume. If yesterday ended at +1.20 BTC, today ends at **+1.10 BTC**. | A running measure of aggressor-side volume. Its level depends on the starting history. |
| SMA50 and SMA200 | Arithmetic mean of the last 50 or 200 **daily closing prices**, including today's close | Each close has equal weight. One loaded day produces a mart row with a null SMA. The first complete 50-day window produces the first SMA50. |

A positive close-to-open price move can coexist with negative signed volume, as in this example. Price measures where executions occurred. Signed volume measures how much BTC each side initiated. The code returns null for a zero-volume VWAP or imbalance because the denominator is zero. [Metric implementation](../src/transforms.py)

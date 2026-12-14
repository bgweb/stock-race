"""Fetch completed one-minute bars; retain older verified samples if a feed fails."""
import json, math, time
from pathlib import Path
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor
import yfinance as yf

ROOT = Path(__file__).resolve().parents[1] / 'site'
config = json.loads((ROOT / 'contest.json').read_text())
path = ROOT / 'data.json'
old = json.loads(path.read_text())
start = datetime.fromisoformat(config['start'].replace('Z', '+00:00'))
end = datetime.fromisoformat(config['end'].replace('Z', '+00:00'))
now = datetime.now(timezone.utc)
cutoff = min(now.replace(second=0, microsecond=0), end)

def iso(d):
    return d.astimezone(timezone.utc).isoformat().replace('+00:00','Z')

def fetch(player):
    symbol = player['ticker']
    prior = old.get('series', {}).get(symbol, {})
    points = dict(prior.get('points', []))
    error = None
    if cutoff <= start:
        return symbol, prior, None
    try:
        ticker = yf.Ticker(symbol)
        # Yahoo's one-minute data has a short retention window. Never request
        # prices after the competition; never count an incomplete candle.
        df = ticker.history(start=start, end=cutoff, interval='1m', prepost=True,
                            auto_adjust=False, actions=False, timeout=15, raise_errors=True)
        currency = ticker.history_metadata.get('currency')
        if currency != player['currency']:
            raise ValueError(f'Expected {player["currency"]}, provider reports {currency}')
        incoming = {}
        for t, value in df['Close'].items():
            t = t.to_pydatetime().astimezone(timezone.utc)
            bar_end = t + timedelta(minutes=1)
            if start <= t and bar_end <= cutoff and math.isfinite(float(value)) and value > 0:
                incoming[iso(bar_end)] = round(float(value), 6)
        if not incoming:
            raise ValueError('No completed minute bars returned')
        points.update(incoming)
        last = max(incoming)
        # Preserve prior quotes even if a response is truncated.
        prior = {'points': sorted(points.items()), 'checked': iso(now),
                 'providerLatest': last, 'currency': currency}
    except Exception as exc:
        error = str(exc)[:250]
        print(f'{symbol}: {error}', flush=True)
    return symbol, prior, error

# After the contest, allow late vendor data to settle for 30 minutes, then
# preserve the final dataset on future manual runs instead of querying old bars.
if old.get('final'):
    print('Final dataset already saved.')
    raise SystemExit(0)
with ThreadPoolExecutor(max_workers=3) as pool:
    results = list(pool.map(fetch, config['players']))
series = {symbol: value for symbol, value, _ in results if value.get('points')}
errors = {symbol: error for symbol, _, error in results if error}
# Final only if each asset has a successful query and a sufficiently recent quote.
# All seven US stocks are in premarket at the 11:05 GMT finish.
complete = len(series) == len(config['players']) and not errors and all(
    datetime.fromisoformat(v['points'][-1][0].replace('Z','+00:00')) >= end-timedelta(minutes=20)
    for v in series.values())
final = now >= end + timedelta(minutes=30) and complete
out = {'updated': iso(now), 'series': series, 'errors': errors, 'final': final}
path.write_text(json.dumps(out, separators=(',',':'))+'\n')
print(f'{len(series)}/8 feeds available; errors={len(errors)}; final={final}')

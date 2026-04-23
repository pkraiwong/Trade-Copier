"""
copy_trader.py – Multi-account copy trading execution panel

Usage:
    python copy_trader.py [--port 8082] [--symbol MNQ]

Place in same directory as ihf_core.py and vps_trader.py.
Credentials are read from the shared .env file.
"""

import argparse, json, logging, math, os, sys, threading, time
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

ET        = ZoneInfo('America/New_York')
_HERE     = os.path.dirname(os.path.abspath(__file__))
_ENV_FILE = os.path.join(_HERE, '.env')
_CFG_FILE = os.path.join(_HERE, 'copy_trader_config.json')

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s  %(levelname)-7s  %(message)s',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('copy_trader.log', encoding='utf-8'),
    ]
)
log = logging.getLogger('ct')

sys.path.insert(0, _HERE)
try:
    from ihf_core import ProjectXAPI, TICK_SIZE, TICK_USD
except ImportError:
    log.error('ihf_core.py not found – place copy_trader.py in the same directory')
    sys.exit(1)


# ── persistence ───────────────────────────────────────────────────────────────

def _load_env() -> dict:
    env = {}
    if not os.path.exists(_ENV_FILE):
        return env
    with open(_ENV_FILE, encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith('#') or '=' not in line:
                continue
            k, _, v = line.partition('=')
            env[k.strip()] = v.strip().strip('"').strip("'")
    return env


def _load_cfg() -> dict:
    defaults = {
        'symbol': 'MNQ',
        'base_contracts': 2,
        'trim_pct': 50,
        'fast_mode': False,
        'accounts': [],   # [{id, multiplier, enabled}]
    }
    if not os.path.exists(_CFG_FILE):
        return defaults
    try:
        with open(_CFG_FILE) as f:
            saved = json.load(f)
        defaults.update(saved)
        return defaults
    except Exception:
        return defaults


def _save_cfg():
    cfg = {
        'symbol':         _S['symbol'],
        'base_contracts': _S['base_contracts'],
        'trim_pct':       _S['trim_pct'],
        'fast_mode':      _S['fast_mode'],
        'accounts': [
            {'id': a['id'], 'multiplier': a['multiplier'], 'enabled': a['enabled']}
            for a in _S['accounts']
        ],
    }
    with open(_CFG_FILE, 'w') as f:
        json.dump(cfg, f, indent=2)


# ── shared state ──────────────────────────────────────────────────────────────

_S: dict = {
    'phase':          'connecting',   # connecting | ready | error
    'symbol':         'MNQ',
    'contract_id':    None,
    'base_contracts': 2,
    'trim_pct':       50,
    'fast_mode':      False,
    'last_price':     0.0,
    'price_ts':       '',
    'accounts':       [],   # see below for shape
    'logs':           [],
    'error':          '',
}
# account shape:
# { id, name, balance, multiplier: float, enabled: bool,
#   position: None | {direction, qty, avg_price} }

_LOCK    = threading.Lock()
_api: ProjectXAPI | None = None
LOG_MAX  = 300


def _wlog(msg: str):
    import datetime as _dt
    ts   = _dt.datetime.now(ET).strftime('%H:%M:%S')
    line = f'{ts}  {msg}'
    log.info(f'[Trade] {msg}')
    with _LOCK:
        _S['logs'].append(line)
        if len(_S['logs']) > LOG_MAX:
            _S['logs'] = _S['logs'][-LOG_MAX:]


# ── position parsing ──────────────────────────────────────────────────────────

def _parse_pos(p: dict, contract_id: str) -> dict | None:
    """Extract position info from a TopStep position record, or None if not this contract."""
    cid = str(p.get('contractId') or p.get('contract_id') or p.get('ContractId') or '')
    if cid and cid != str(contract_id):
        return None

    # net quantity – positive = long, negative = short
    net = (p.get('netPos') or p.get('netPosition') or p.get('NetPos') or
           p.get('size')   or p.get('Size')        or
           p.get('quantity') or p.get('qty') or 0)
    try:
        net = int(net)
    except Exception:
        net = 0
    if net == 0:
        return None

    avg = float(
        p.get('averagePrice') or p.get('avgPrice') or p.get('AveragePrice') or
        p.get('entryPrice')   or p.get('entry_price') or 0
    )
    return {'direction': 'long' if net > 0 else 'short', 'qty': abs(net), 'avg_price': avg}


def _refresh_positions():
    if not _api or not _S.get('contract_id'):
        return
    with _LOCK:
        accts = [a['id'] for a in _S['accounts']]
    for aid in accts:
        try:
            raw = _api.get_open_positions(aid) or []
            pos = None
            for p in raw:
                pos = _parse_pos(p, _S['contract_id'])
                if pos:
                    break
            with _LOCK:
                for a in _S['accounts']:
                    if a['id'] == aid:
                        a['position'] = pos
                        break
        except Exception as e:
            log.debug(f'[Pos] {aid}: {e}')


def _refresh_price():
    if not _api or not _S.get('contract_id'):
        return
    try:
        bars = _api.get_bars(_S['contract_id'], bar_size=1, limit=1, live=False)
        if not bars:
            bars = _api.get_bars(_S['contract_id'], bar_size=1, limit=1, live=True)
        if bars:
            p  = float(bars[-1].get('c') or bars[-1].get('close') or 0)
            ts = str(bars[-1].get('t')   or bars[-1].get('time')  or '')[:16]
            if p > 0:
                with _LOCK:
                    _S['last_price'] = p
                    _S['price_ts']   = ts
    except Exception as e:
        log.debug(f'[Price] {e}')


def _bg_refresh(interval: int = 3):
    while True:
        try:
            _refresh_price()
            _refresh_positions()
        except Exception as e:
            log.warning(f'[BG] {e}')
        time.sleep(interval)


# ── order execution ───────────────────────────────────────────────────────────

def _effective_qty(acct: dict, base: int) -> int:
    return max(1, int(base * float(acct.get('multiplier', 1))))


def _enabled_accounts() -> list:
    with _LOCK:
        return [a for a in _S['accounts'] if a.get('enabled', True)]


def do_buy(base: int) -> list:
    accts = _enabled_accounts()
    cid   = _S['contract_id']
    results = []
    for a in accts:
        qty = _effective_qty(a, base)
        try:
            _api.place_order(a['id'], cid, 0, qty)   # side 0 = buy
            results.append({'id': a['id'], 'name': a['name'], 'qty': qty, 'ok': True})
            _wlog(f"BUY  {qty:>3} {_S['symbol']}  [{a['name']}]  ×{a['multiplier']}")
        except Exception as e:
            results.append({'id': a['id'], 'name': a['name'], 'qty': qty, 'ok': False, 'error': str(e)})
            _wlog(f"BUY  FAILED  [{a['name']}]: {e}")
    _refresh_positions()
    return results


def do_sell(base: int) -> list:
    accts = _enabled_accounts()
    cid   = _S['contract_id']
    results = []
    for a in accts:
        qty = _effective_qty(a, base)
        try:
            _api.place_order(a['id'], cid, 1, qty)   # side 1 = sell
            results.append({'id': a['id'], 'name': a['name'], 'qty': qty, 'ok': True})
            _wlog(f"SELL {qty:>3} {_S['symbol']}  [{a['name']}]  ×{a['multiplier']}")
        except Exception as e:
            results.append({'id': a['id'], 'name': a['name'], 'qty': qty, 'ok': False, 'error': str(e)})
            _wlog(f"SELL FAILED  [{a['name']}]: {e}")
    _refresh_positions()
    return results


def do_trim(trim_pct: float) -> list:
    _refresh_positions()
    accts = _enabled_accounts()
    cid   = _S['contract_id']
    results = []
    for a in accts:
        pos = a.get('position')
        if not pos or pos.get('qty', 0) == 0:
            results.append({'id': a['id'], 'name': a['name'], 'qty': 0, 'ok': True, 'skip': 'flat'})
            continue
        orig = pos['qty']
        qty  = math.ceil(orig * trim_pct / 100)
        side = 1 if pos['direction'] == 'long' else 0   # close opposite side
        try:
            _api.place_order(a['id'], cid, side, qty)
            results.append({'id': a['id'], 'name': a['name'], 'qty': qty, 'ok': True})
            _wlog(f"TRIM {qty:>3} {_S['symbol']}  [{a['name']}]  ({trim_pct:.0f}% of {orig})")
        except Exception as e:
            results.append({'id': a['id'], 'name': a['name'], 'qty': qty, 'ok': False, 'error': str(e)})
            _wlog(f"TRIM FAILED  [{a['name']}]: {e}")
    _refresh_positions()
    return results


def do_close() -> list:
    _refresh_positions()
    accts = _enabled_accounts()
    cid   = _S['contract_id']
    results = []
    for a in accts:
        pos = a.get('position')
        if not pos or pos.get('qty', 0) == 0:
            results.append({'id': a['id'], 'name': a['name'], 'qty': 0, 'ok': True, 'skip': 'flat'})
            continue
        qty  = pos['qty']
        side = 1 if pos['direction'] == 'long' else 0
        try:
            _api.place_order(a['id'], cid, side, qty)
            results.append({'id': a['id'], 'name': a['name'], 'qty': qty, 'ok': True})
            _wlog(f"CLOSE {qty:>3} {_S['symbol']}  [{a['name']}]  {pos['direction'].upper()}")
        except Exception as e:
            results.append({'id': a['id'], 'name': a['name'], 'qty': qty, 'ok': False, 'error': str(e)})
            _wlog(f"CLOSE FAILED [{a['name']}]: {e}")
    _refresh_positions()
    return results


# ── HTTP server ───────────────────────────────────────────────────────────────

class _Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def _send(self, code: int, body, ctype: str = 'application/json'):
        data = json.dumps(body) if not isinstance(body, (str, bytes)) else body
        if isinstance(data, str):
            data = data.encode()
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Access-Control-Allow-Origin', '*')
        self.end_headers()
        self.wfile.write(data)

    def _snap(self) -> dict:
        with _LOCK:
            return {
                'phase':          _S['phase'],
                'symbol':         _S['symbol'],
                'base_contracts': _S['base_contracts'],
                'trim_pct':       _S['trim_pct'],
                'fast_mode':      _S['fast_mode'],
                'last_price':     _S['last_price'],
                'price_ts':       _S['price_ts'],
                'error':          _S['error'],
                'accounts':       list(_S['accounts']),
                'logs':           list(_S['logs']),
            }

    def do_GET(self):
        path = urlparse(self.path).path
        if path in ('/', '/index.html', '/copy_trader_ui.html'):
            for name in ('copy_trader_ui.html',):
                fp = os.path.join(_HERE, name)
                if os.path.exists(fp):
                    with open(fp, 'rb') as f:
                        data = f.read()
                    self._send(200, data, 'text/html; charset=utf-8')
                    return
            self._send(404, b'copy_trader_ui.html not found', 'text/plain')
        elif path == '/api/status':
            self._send(200, self._snap())
        else:
            self._send(404, {'error': 'not found'})

    def do_POST(self):
        path   = urlparse(self.path).path
        length = int(self.headers.get('Content-Length', 0))
        body   = json.loads(self.rfile.read(length)) if length else {}

        if _S.get('phase') != 'ready' and path != '/api/status':
            self._send(503, {'error': f"Not ready ({_S.get('phase')})"})
            return

        if path == '/api/buy':
            base = max(1, int(body.get('base', _S['base_contracts'])))
            self._send(200, {'ok': True, 'results': do_buy(base)})

        elif path == '/api/sell':
            base = max(1, int(body.get('base', _S['base_contracts'])))
            self._send(200, {'ok': True, 'results': do_sell(base)})

        elif path == '/api/trim':
            pct = float(body.get('trim_pct', _S['trim_pct']))
            self._send(200, {'ok': True, 'results': do_trim(pct)})

        elif path == '/api/close':
            self._send(200, {'ok': True, 'results': do_close()})

        elif path == '/api/update-account':
            aid  = str(body.get('account_id', ''))
            mult = max(0.1, min(50.0, float(body.get('multiplier', 1))))
            enab = bool(body.get('enabled', True))
            with _LOCK:
                for a in _S['accounts']:
                    if a['id'] == aid:
                        a['multiplier'] = mult
                        a['enabled']    = enab
                        break
            _save_cfg()
            self._send(200, {'ok': True})

        elif path == '/api/update-config':
            with _LOCK:
                if 'base_contracts' in body:
                    _S['base_contracts'] = max(1, min(50, int(body['base_contracts'])))
                if 'trim_pct' in body:
                    _S['trim_pct'] = max(1, min(100, float(body['trim_pct'])))
                if 'fast_mode' in body:
                    _S['fast_mode'] = bool(body['fast_mode'])
            _save_cfg()
            self._send(200, {'ok': True})

        elif path == '/api/refresh':
            _refresh_price()
            _refresh_positions()
            self._send(200, self._snap())

        else:
            self._send(404, {'error': 'not found'})

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()


# ── main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description='Copy Trader – multi-account execution panel')
    parser.add_argument('--port',   type=int, default=8082, help='Web UI port (default 8082)')
    parser.add_argument('--symbol', default='',            help='Contract symbol (default MNQ)')
    args = parser.parse_args()

    env = _load_env()
    cfg = _load_cfg()

    ts_user   = env.get('TS_USER',   '')
    ts_apikey = env.get('TS_APIKEY', '')
    symbol    = args.symbol or cfg.get('symbol') or env.get('SYMBOL', 'MNQ')

    if not ts_user or not ts_apikey:
        log.error('TS_USER and TS_APIKEY must be set in .env  (shared with vps_trader)')
        sys.exit(1)

    with _LOCK:
        _S['symbol']         = symbol
        _S['base_contracts'] = cfg.get('base_contracts', 2)
        _S['trim_pct']       = cfg.get('trim_pct', 50)
        _S['fast_mode']      = cfg.get('fast_mode', False)

    # start web server immediately so UI is accessible while connecting
    srv = HTTPServer(('0.0.0.0', args.port), _Handler)
    threading.Thread(target=srv.serve_forever, daemon=True, name='web').start()
    log.info(f'Copy Trader UI → http://0.0.0.0:{args.port}')

    # connect TopStep
    global _api
    log.info('Connecting to TopStepX…')
    try:
        _api = ProjectXAPI()
        _api.login(ts_user, ts_apikey)
    except Exception as e:
        log.error(f'TopStep login failed: {e}')
        with _LOCK:
            _S['phase'] = 'error'
            _S['error'] = str(e)
        sys.exit(1)

    # load accounts
    raw_accts = _api.get_accounts() or []
    if not raw_accts:
        log.error('No TopStep accounts found')
        sys.exit(1)

    saved_map = {a['id']: a for a in cfg.get('accounts', [])}
    acct_list = []
    for a in raw_accts:
        aid  = str(a['id'])
        name = a.get('name') or a.get('accountName') or f'Account {aid}'
        sv   = saved_map.get(aid, {})
        acct_list.append({
            'id':         aid,
            'name':       name,
            'balance':    float(a.get('balance') or a.get('currentBalance') or 0),
            'multiplier': float(sv.get('multiplier', 1)),
            'enabled':    bool(sv.get('enabled', True)),
            'position':   None,
        })
    with _LOCK:
        _S['accounts'] = acct_list

    # resolve contract ID
    contracts = _api.get_contracts(symbol)
    if not contracts:
        log.error(f'Contract {symbol!r} not found')
        sys.exit(1)
    cid = contracts[0]['id']
    with _LOCK:
        _S['contract_id'] = cid
    log.info(f'Contract: {symbol}  ID={cid}')

    # initial data refresh
    _refresh_price()
    _refresh_positions()
    with _LOCK:
        _S['phase'] = 'ready'
    log.info(f'Ready – {len(acct_list)} account(s)  price=${_S["last_price"]:.2f}')
    log.info('Hotkeys: B=Buy  S=Sell  T=Trim  X=Close All')

    # background refresh thread
    threading.Thread(target=_bg_refresh, args=(3,), daemon=True, name='refresh').start()

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        log.info('Shutting down…')


if __name__ == '__main__':
    main()

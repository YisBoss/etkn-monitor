"""em 只读统计侧车：给 etkn-monitor 提供 organize.records 的精确口径。

只暴露固定查询，不接受任意 SQL；默认只读事务。
"""
import os, json, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs
import psycopg2
import psycopg2.extras

DSN = dict(host=os.getenv('DB_HOST', 'db'), port=int(os.getenv('DB_PORT', '5432')),
           dbname=os.getenv('DB_NAME', 'etkn'), user=os.getenv('DB_USER', 'etkn'),
           password=os.getenv('DB_PASSWORD', ''), connect_timeout=5,
           options='-c default_transaction_read_only=on')

NEW_PAT = ('当前无旧版', '直接接收')
REWRITE_PAT = ('替换', '洗版')


def _conn():
    return psycopg2.connect(**DSN)


def stats(since: str, until: str = None):
    sql = """
    SELECT status,
           COALESCE(reason,'') AS reason,
           COUNT(*) AS n
      FROM organize.records
     WHERE processed_at >= %s
       AND (%s IS NULL OR processed_at < %s)
     GROUP BY 1,2
    """
    out = {'since': since, 'success': 0, 'new': 0, 'rewrite': 0, 'other_success': 0,
           'failed': 0, 'unrecognized': 0, 'dup': 0, 'wash_skip': 0,
           'by_reason': []}
    with _conn() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, (since, until, until))
        rows = cur.fetchall()
    for r in rows:
        n, st, rs = int(r['n']), r['status'], r['reason']
        if st == 'success':
            out['success'] += n
            if any(p in rs for p in REWRITE_PAT):
                out['rewrite'] += n
            elif any(p in rs for p in NEW_PAT):
                out['new'] += n
            else:
                out['other_success'] += n
        elif st == 'failed':
            out['failed'] += n
        elif st == 'unrecognized':
            out['unrecognized'] += n
            if '已存在相同 SHA1' in rs or '已入库' in rs:
                out['dup'] += n
            elif '槽位' in rs and ('跳过' in rs or '不优于' in rs):
                out['wash_skip'] += n
        out['by_reason'].append({'status': st, 'reason': rs[:60], 'n': n})
    out['by_reason'].sort(key=lambda x: -x['n'])
    out['by_reason'] = out['by_reason'][:12]
    out['unrecognized_real'] = out['unrecognized'] - out['dup'] - out['wash_skip']
    return out


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        try:
            if u.path == '/health':
                body = {'ok': True}
            elif u.path == '/stats':
                since = (q.get('since') or [''])[0]
                if not since:
                    since = datetime.datetime.now().replace(hour=0, minute=0, second=0,
                                                            microsecond=0).isoformat()
                body = stats(since, (q.get('until') or [None])[0])
            else:
                self.send_response(404); self.end_headers(); return
            raw = json.dumps(body, ensure_ascii=False).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
        except Exception as e:
            raw = json.dumps({'error': '%s: %s' % (type(e).__name__, e)}, ensure_ascii=False).encode()
            self.send_response(500)
            self.send_header('Content-Type', 'application/json; charset=utf-8')
            self.send_header('Content-Length', str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)


if __name__ == '__main__':
    ThreadingHTTPServer(('0.0.0.0', int(os.getenv('PORT', '8630'))), H).serve_forever()

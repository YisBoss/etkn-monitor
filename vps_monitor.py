"""em 链路监控 + 带宽档位 A/B（v3.20.0）

能力
  1) 采集：存活 / 负载 / 内存 / 磁盘 / 服务状态 / TCP 连接数 / 月流量 / NAS→VPS RTT
  2) A/B：对 Hysteria2（Brutal）节点逐个档位改 bandwidth.up → 重启 → 用 NAS 侧 hy2 HTTP 代理测吞吐
     单流（vps_test_mb）+ 并发（vps_test_conc 路），得分 = 0.6*并发 + 0.4*单流
  3) 建议 + 一键应用：应用后复测，得分比应用前差 15% 以上自动回滚

注意
  - 只有 kind='hy2' 的目标允许改档；kind='entry'（如 103 中转）只监控
  - 改档必须改 VPS 上的 hysteria 配置文件并重启 systemd 服务，绝不改 NAS 侧 client.yaml
  - 测速流量走 NAS 宿主 hy2 客户端（http 代理，默认 0.0.0.0:10809，仅内网可达）
  - 所有状态落 /app/data/vps_state.json，重启不丢
"""
import json
import os
import re
import shlex
import socket
import statistics
import subprocess
from datetime import datetime, timedelta, timezone
import threading
import time
import urllib.request

STATE_PATH = '/app/data/vps_state.json'
CST = timezone(timedelta(hours=8))     # 容器是 UTC，A/B 窗口与展示统一按北京时间


def _cst(ts=None, fmt='%H:%M'):
    return (datetime.fromtimestamp(ts, CST) if ts else datetime.now(CST)).strftime(fmt)
_lock = threading.Lock()
_state = {'targets': {}, 'abtest': {}, 'running': {}, 'meta': {}, 'pending_restore': {}, 'v6test': {}, 'usage': {}}


# ---------------------------------------------------------------- 状态持久化
def _load_state():
    try:
        with open(STATE_PATH, 'r', encoding='utf-8') as f:
            d = json.load(f)
        if isinstance(d, dict):
            _state.update({k: d.get(k, _state[k]) for k in _state})
    except FileNotFoundError:
        pass
    except Exception as e:
        print('[vps] 状态文件损坏：%s' % e, flush=True)


def _save_state():
    try:
        tmp = STATE_PATH + '.tmp'
        with open(tmp, 'w', encoding='utf-8') as f:
            json.dump(_state, f, ensure_ascii=False, indent=1)
        os.replace(tmp, STATE_PATH)
    except Exception as e:
        print('[vps] 状态写入失败：%s' % e, flush=True)


# ---------------------------------------------------------------- 远程执行
def _ssh_prefix(t):
    host = str(t.get('host') or '').strip()
    port = int(t.get('port') or 22)
    user = str(t.get('user') or 'root')
    if not host:
        raise ValueError('目标缺少 host')
    base = ['-o', 'StrictHostKeyChecking=no',
            '-o', 'UserKnownHostsFile=/dev/null', '-o', 'LogLevel=ERROR',
            '-o', 'ConnectTimeout=8', '-p', str(port)]
    if (t.get('auth') or 'key') == 'password':
        # 注意：BatchMode=yes 会关掉密码认证，密码模式绝不能带
        return 'sshpass -p %s ssh %s %s@%s' % (
            shlex.quote(str(t.get('password') or '')), ' '.join(base), user, host)
    return 'ssh -i %s %s %s@%s' % (
        shlex.quote(str(t.get('key') or '')), ' '.join(['-o', 'BatchMode=yes'] + base), user, host)


def run_ssh(t, cmd, timeout=30):
    full = '%s %s' % (_ssh_prefix(t), shlex.quote(cmd))
    try:
        p = subprocess.run(full, shell=True, capture_output=True, text=True, timeout=timeout)
        return p.returncode, ((p.stdout or '') + (p.stderr or '')).strip()
    except subprocess.TimeoutExpired:
        return 124, 'timeout after %ss' % timeout


PROBE_SH = r'''
echo "HOST=$(hostname 2>/dev/null)"
echo "UP=$(cut -d. -f1 /proc/uptime)"
echo "LOAD=$(cut -d' ' -f1-3 /proc/loadavg)"
echo "NC=$(nproc 2>/dev/null || grep -c ^processor /proc/cpuinfo)"
awk '/^MemTotal:/{t=$2}/^MemAvailable:/{a=$2}END{print "MEM="t" "a}' /proc/meminfo
df -Pk / | awk 'NR==2{print "DISK="$2" "$4}'
echo "SVC=$(systemctl is-active %(svc)s 2>/dev/null || echo unknown)"
echo "CONN=$(ss -Htn state established 2>/dev/null | wc -l)"
awk '/:/{gsub(":","",$1); if ($1 ~ /^(eth|ens|enp|eno)/) {rx+=$2; tx+=$10}}END{printf "NET=%%.0f %%.0f\n", rx, tx}' /proc/net/dev
ip -6 addr show scope global 2>/dev/null | awk '/inet6/{split($2,a,"/"); if (a[1] !~ /^fd/) {print "V6="a[1]; exit}}'
grep -m1 '^  up:' %(cfg)s 2>/dev/null | awk '{print "BWUP="$2" "$3}'
grep -m1 '^  down:' %(cfg)s 2>/dev/null | awk '{print "BWDN="$2" "$3}'
'''


def _tcp_rtt(host, port, n=3):
    vals = []
    for _ in range(n):
        t0 = time.time()
        try:
            s = socket.create_connection((host, int(port)), timeout=5)
            vals.append((time.time() - t0) * 1000)
            s.close()
        except Exception:
            pass
        time.sleep(0.1)
    return round(statistics.median(vals), 1) if vals else None


def probe(t, timeout=25):
    """采集一台 VPS 的指标，返回 dict（永不抛异常）。"""
    out = {'name': t.get('name') or t.get('host'), 'host': t.get('host'),
           'kind': t.get('kind') or 'hy2', 'ts': time.time(), 'ok': False}
    svc = str(t.get('service') or '').strip()
    cfg = str(t.get('config') or '').strip()
    cmd = PROBE_SH % ({'svc': shlex.quote(svc) if svc else 'none',
                       'cfg': shlex.quote(cfg) if cfg else '/nonexistent'})
    rc, txt = run_ssh(t, cmd, timeout=timeout)
    out['ssh_rc'] = rc
    kv = {}
    for line in txt.splitlines():
        if '=' in line:
            k, v = line.split('=', 1)
            kv[k.strip()] = v.strip()
    if rc == 0 and kv.get('HOST'):
        out['ok'] = True
        out['hostname'] = kv.get('HOST')
        try:
            out['uptime_s'] = int(float(kv.get('UP') or 0))
        except Exception:
            out['uptime_s'] = None
        try:
            out['load1'] = float((kv.get('LOAD') or '0').split()[0])
        except Exception:
            out['load1'] = None
        out['ncpu'] = int(kv.get('NC') or 1)
        try:
            mt, ma = [int(x) for x in (kv.get('MEM') or '0 0').split()[:2]]
            out['mem_total_mb'] = round(mt / 1024)
            out['mem_used_mb'] = round((mt - ma) / 1024)
            out['mem_pct'] = round((mt - ma) * 100.0 / mt, 1) if mt else None
        except Exception:
            pass
        try:
            dt, da = [int(x) for x in (kv.get('DISK') or '0 0').split()[:2]]
            out['disk_total_gb'] = round(dt / 1048576, 1)
            out['disk_free_gb'] = round(da / 1048576, 1)
            out['disk_pct'] = round((dt - da) * 100.0 / dt, 1) if dt else None
        except Exception:
            pass
        out['service'] = svc
        out['service_active'] = kv.get('SVC') or 'unknown'
        try:
            out['conns'] = int(kv.get('CONN') or 0)
        except Exception:
            out['conns'] = None
        try:
            rx, tx = [int(float(x)) for x in (kv.get('NET') or '0 0').split()[:2]]
            out['rx_gb'] = round(rx / 1073741824, 2)
            out['tx_gb'] = round(tx / 1073741824, 2)
            out.update(_accumulate_usage(t, rx, tx, quota_gb=t.get('quota_gb'),
                                         reset_day=t.get('reset_day') or 1))
        except Exception:
            pass
        if kv.get('BWUP'):
            out['bw_up'] = kv.get('BWUP')
        if kv.get('BWDN'):
            out['bw_down'] = kv.get('BWDN')
        if kv.get('V6'):
            out['ipv6'] = kv.get('V6')
    else:
        out['error'] = (txt or 'SSH 失败')[:300]
    out['rtt_ms'] = _tcp_rtt(t.get('host'), int(t.get('port') or 22), 2)
    v6 = out.get('ipv6') or str(t.get('ipv6') or '').strip()
    if v6:
        out['rtt6_ms'] = _tcp_rtt(v6, int(t.get('port') or 22), 2)   # v6 能直连才算可用
    with _lock:
        _state['targets'][out['name']] = out
        _state['targets'][out['name']]['history'] = _push_history(
            _state['targets'][out['name']].get('history'), out)
    _save_state()
    return out


def _push_history(hist, cur, keep=288):
    hist = list(hist or [])
    hist.append({'ts': cur['ts'], 'ok': cur['ok'], 'load1': cur.get('load1'),
                 'mem_pct': cur.get('mem_pct'), 'disk_pct': cur.get('disk_pct'),
                 'rtt_ms': cur.get('rtt_ms'), 'bw_up': cur.get('bw_up')})
    return hist[-keep:]


def _month_traffic(name, rx, tx):
    """按月累计（以首次采样为基线，跨月自动归零）。"""
    month = time.strftime('%Y-%m')
    rec = (_state.setdefault('meta', {}).setdefault('traffic', {})).get(name)
    if not rec or rec.get('month') != month or rx < rec.get('rx0', 0) or tx < rec.get('tx0', 0):
        rec = {'month': month, 'rx0': rx, 'tx0': tx}
        _state['meta']['traffic'][name] = rec
    return {'month_rx_gb': round((rx - rec['rx0']) / 1073741824, 2),
            'month_tx_gb': round((tx - rec['tx0']) / 1073741824, 2),
            'month': month}


# ---------------------------------------------------------------- 流量用量（按计费周期累计 + 校准）
def _cycle_start(reset_day):
    day = max(1, min(28, int(reset_day or 1)))
    now = datetime.now(CST)
    if now.day >= day:
        start = now.replace(day=day, hour=0, minute=0, second=0, microsecond=0)
    else:
        prev = (now.replace(day=1) - timedelta(days=1))
        start = prev.replace(day=day, hour=0, minute=0, second=0, microsecond=0)
    return start


def _accumulate_usage(t, rx, tx, quota_gb=None, reset_day=1):
    """按「计费周期」累计流量：每轮取 /proc/net/dev 增量累加，重启（计数变小）时丢弃该轮。
    返回 dict：已用/配额/百分比/剩余/周期起点。"""
    name = t.get('name') or t.get('host')
    cycle = _cycle_start(reset_day).date().isoformat()
    with _lock:
        rec = (_state.get('usage') or {}).get(name) or {}
        if rec.get('cycle') != cycle:
            rec = {'cycle': cycle, 'used': 0, 'last_rx': rx, 'last_tx': tx, 'offset': 0.0}
        else:
            d_rx = rx - int(rec.get('last_rx') or 0)
            d_tx = tx - int(rec.get('last_tx') or 0)
            if d_rx >= 0 and d_tx >= 0:
                rec['used'] = int(rec.get('used') or 0) + d_rx + d_tx
            rec['last_rx'], rec['last_tx'] = rx, tx
        _state.setdefault('usage', {})[name] = rec
    used = rec['used'] / 1073741824.0
    offset = float(rec.get('offset') or 0)
    total = max(0.0, used + offset)
    out = {'cycle': cycle, 'cycle_used_gb': round(used, 2), 'cycle_total_gb': round(total, 2),
           'calibrated_at': rec.get('calibrated_at')}
    if quota_gb:
        q = float(quota_gb)
        out.update({'quota_gb': q, 'used_pct': round(total * 100.0 / q, 1) if q else None,
                    'remain_gb': round(max(q - total, 0), 2)})
    return out


def calibrate(name, used_gb, targets):
    """把手上的「服务商面板已用」当成真值：offset = 面板值 − 本机累计值。"""
    t = next((x for x in targets if (x.get('name') or x.get('host')) == name), None)
    if not t:
        return {'ok': False, 'err': '未找到目标 %s' % name}
    rec = (_state.get('usage') or {}).get(name)
    if not rec:
        return {'ok': False, 'err': '还没有采集到该目标的流量基线，请先「立即采集」'}
    base = rec['used'] / 1073741824.0
    rec['offset'] = round(float(used_gb) - base, 3)
    rec['calibrated_at'] = _cst(fmt='%Y-%m-%d %H:%M')
    _save_state()
    return {'ok': True, 'target': name, 'offset_gb': rec['offset'], 'base_gb': round(base, 2),
            'panel_gb': float(used_gb)}


# ---------------------------------------------------------------- 吞吐测试
def _fetch_once(proxy, url, timeout=40):
    op = urllib.request.build_opener(urllib.request.ProxyHandler({'http': proxy, 'https': proxy}))
    t0 = time.time()
    n = 0
    r = op.open(url, timeout=timeout)
    while time.time() - t0 < timeout:
        b = r.read(262144)
        if not b:
            break
        n += len(b)
    dt = max(time.time() - t0, 0.001)
    return n, dt


def _warm(proxy, timeout=50):
    """等服务端重启后隧道恢复：连续两次 64KB 小请求成功才算通。
    坑：hysteria-server restart 后客户端要重新握手，头几秒新连接会拿到 502 Bad Gateway，
    直接开测会把整档判成失败（实测 4 档全 0）。"""
    url = 'http://cachefly.cachefly.net/10mb.test'
    t0 = time.time()
    streak = 0
    last = ''
    while time.time() - t0 < timeout:
        try:
            op = urllib.request.build_opener(urllib.request.ProxyHandler({'http': proxy, 'https': proxy}))
            r = op.open(url, timeout=12)
            r.read(65536)
            r.close()
            streak += 1
            if streak >= 2:
                return True, round(time.time() - t0, 1)
        except Exception as e:
            streak = 0
            last = '%s: %s' % (type(e).__name__, str(e)[:60])
        time.sleep(2)
    return False, last


def measure(proxy, mb=10, conc=8, rounds=3, warm=False):
    """返回 {'single','conc','single_raw','err'}（Mbps）。"""
    url = 'http://cachefly.cachefly.net/%dmb.test' % (10 if mb <= 10 else 100)
    if warm:
        _warm(proxy)
    singles = []
    err = ''
    attempts = 0
    while len(singles) < rounds and attempts < rounds * 2:   # 单流失败重试，避免一次抖动判死
        attempts += 1
        try:
            n, dt = _fetch_once(proxy, url)
            singles.append(n * 8 / dt / 1e6)
        except Exception as e:
            err = '%s: %s' % (type(e).__name__, str(e)[:80])
            time.sleep(1.5)
    single = round(statistics.median(singles), 1) if singles else 0.0
    try:
        import concurrent.futures as cf
        with cf.ThreadPoolExecutor(max_workers=conc) as ex:
            res = list(ex.map(lambda _: _fetch_once(proxy, url), range(conc)))
        total_bytes = sum(r[0] for r in res)
        wall = max(r[1] for r in res)
        conc_mbps = round(total_bytes * 8 / wall / 1e6, 1)
    except Exception as e:
        conc_mbps = 0.0
        err = err or '%s: %s' % (type(e).__name__, str(e)[:80])
    return {'single': single, 'conc': conc_mbps, 'single_raw': [round(x, 1) for x in singles],
            'err': err, 'score': round(0.6 * conc_mbps + 0.4 * single, 1)}


# ---------------------------------------------------------------- v6 吞吐
def v6_measure(t, proxy_v6, mb=10, conc=8):
    """走 IPv6 隧道测一次吞吐。v6 隧道由 NAS 宿主的 hy2-client-v6 提供（0.0.0.0:10819），
    容器本身没有 v6 出口，所以不在容器内起客户端。"""
    name = t.get('name') or t.get('host')
    v6 = str(t.get('ipv6') or (_state['targets'].get(name) or {}).get('ipv6') or '').strip()
    if not v6:
        return {'ok': False, 'err': '该目标未检测到 IPv6 地址', 'ts': time.time()}
    if not proxy_v6:
        return {'ok': False, 'err': '未配置 v6 测速出口（vps_proxy_v6）', 'ts': time.time()}
    with _lock:
        if _state['running'].get(name):
            return {'ok': False, 'err': '该目标有任务在跑'}
        _state['running'][name] = True
    out = {'ok': False, 'ts': time.time(), 'ipv6': v6, 'proxy': proxy_v6}
    try:
        ok, msg = _warm(proxy_v6, timeout=30)
        if not ok:
            out['err'] = 'v6 隧道未就绪：%s（检查 NAS 上 hy2-client-v6 服务）' % msg
            return out
        m = measure(proxy_v6, mb=mb, conc=conc)
        out.update(m)
        out['ok'] = bool(m.get('single') or m.get('conc'))
    except Exception as e:
        out['err'] = '%s: %s' % (type(e).__name__, str(e)[:120])
    finally:
        with _lock:
            _state['running'][name] = False
            _state.setdefault('v6test', {})[name] = out
        _save_state()
    return out


# ---------------------------------------------------------------- 改档
def set_bandwidth(t, up_mbps):
    """只改 VPS 上 hysteria 配置里的 bandwidth.up 并重启服务。"""
    cfg = str(t.get('config') or '').strip()
    svc = str(t.get('service') or '').strip()
    if not cfg or not svc:
        return False, '目标未配置 config/service'
    up = int(up_mbps)
    cmd = ("cp -a %(cfg)s %(cfg)s.bak-em && "
           "sed -i -E 's/^  up: .*/  up: %(up)d mbps/' %(cfg)s && "
           "grep -m1 '^  up:' %(cfg)s && systemctl restart %(svc)s && sleep 2 && "
           "systemctl is-active %(svc)s" % {'cfg': shlex.quote(cfg), 'up': up, 'svc': shlex.quote(svc)})
    rc, txt = run_ssh(t, cmd, timeout=90)
    ok = rc == 0 and 'active' in txt and ('%d mbps' % up) in txt
    return ok, txt[-300:]


def abtest(t, proxy, options, mb=10, conc=8):
    """逐档位测速，结束后恢复原档。返回完整结果（同时写状态）。"""
    name = t.get('name') or t.get('host')
    with _lock:
        if _state['running'].get(name):
            return {'ok': False, 'err': '该目标上一轮 A/B 还在跑'}
        _state['running'][name] = True
    try:
        rc, txt = run_ssh(t, "grep -m1 '^  up:' %s | awk '{print $2}'" % shlex.quote(t.get('config') or ''))
        try:
            original = int(float((txt or '').split()[0]))
        except Exception:
            original = None
        if original:                      # 记住原档：中途重启/崩溃后由 start_thread 兜底恢复
            with _lock:
                _state['pending_restore'][name] = original
            _save_state()
        results = []
        for opt in options:
            opt = int(opt)
            row = {'up': opt, 'ts': time.time()}
            ok, msg = set_bandwidth(t, opt)
            row['set_ok'] = ok
            if not ok:
                row['err'] = msg
                results.append(row)
                continue
            time.sleep(3)               # 等服务稳定 + 旧连接退场
            _warm(proxy, timeout=60)    # 重启后隧道重握手，不通就干等会拿 502
            m = measure(proxy, mb=mb, conc=conc)
            row.update(m)
            results.append(row)
            with _lock:
                _state['abtest'].setdefault(name, {})['progress'] = {
                    'ts': time.time(), 'done': len(results), 'total': len(options),
                    'last': row}
            _save_state()
        # 恢复原档
        restored = None
        if original:
            restored, _ = set_bandwidth(t, original)
            if restored:
                with _lock:
                    _state['pending_restore'].pop(name, None)
                _save_state()
        valid = [r for r in results if r.get('score') and r.get('set_ok')]
        best = max(valid, key=lambda r: r['score']) if valid else None
        stable = bool(valid) and (max(r['single'] for r in valid) /
                                  max(min(r['single'] for r in valid), 1) < 1.35)
        out = {'ok': bool(valid), 'target': name, 'ts': time.time(), 'original': original,
               'restored': restored, 'results': results,
               'best': best, 'single_stable': stable,
               'window': _cst(), 'proxy': proxy,
               'params': {'mb': mb, 'conc': conc}}
        if not valid:
            out['err'] = '全部档位测速失败，检查 NAS hy2 客户端与代理端口'
    finally:
        with _lock:
            _state['running'][name] = False
    with _lock:
        _state['abtest'][name] = {k: out.get(k) for k in
                                  ('ok', 'ts', 'original', 'restored', 'results', 'best',
                                   'single_stable', 'window', 'params', 'err')}
        hist = _state['meta'].setdefault('ab_history', {}).setdefault(name, [])
        hist.append({'ts': out['ts'], 'window': out['window'], 'original': out.get('original'),
                     'best': (out.get('best') or {}).get('up'),
                     'rows': [{'up': r.get('up'), 'single': r.get('single'),
                               'conc': r.get('conc'), 'score': r.get('score')} for r in results]})
        _state['meta']['ab_history'][name] = hist[-60:]
    _save_state()
    return out


def apply_up(t, proxy, up, mb=10, conc=8):
    """一键改档：先测当前，再改，再测；差 15% 以上自动回滚。"""
    name = t.get('name') or t.get('host')
    with _lock:
        if _state['running'].get(name):
            return {'ok': False, 'err': '该目标有任务在跑'}
        _state['running'][name] = True
    try:
        rc, txt = run_ssh(t, "grep -m1 '^  up:' %s | awk '{print $2}'" % shlex.quote(t.get('config') or ''))
        try:
            original = int(float((txt or '').split()[0]))
        except Exception:
            original = None
        if original:
            with _lock:
                _state['pending_restore'][name] = original
            _save_state()
        before = measure(proxy, mb=mb, conc=conc)
        ok, msg = set_bandwidth(t, int(up))
        if not ok:
            return {'ok': False, 'err': '改档失败：%s' % msg, 'before': before}
        time.sleep(3)
        _warm(proxy, timeout=60)
        after = measure(proxy, mb=mb, conc=conc)
        worse = before['score'] and after['score'] < before['score'] * 0.85
        rolled = False
        if worse and original:
            rolled, _ = set_bandwidth(t, original)
            _warm(proxy, timeout=60)
        with _lock:
            _state['pending_restore'].pop(name, None)
        out = {'ok': True, 'target': name, 'up': int(up), 'original': original,
               'before': before, 'after': after, 'worse': bool(worse), 'rolled_back': rolled,
               'ts': time.time()}
        with _lock:
            _state['meta'].setdefault('apply_log', {}).setdefault(name, []).append(
                {'ts': out['ts'], 'up': int(up), 'before': before['score'],
                 'after': after['score'], 'rolled_back': rolled})
        return out
    finally:
        with _lock:
            _state['running'][name] = False
        _save_state()


# ---------------------------------------------------------------- 对外
def targets_of(settings):
    ts = settings.get('vps_targets') or []
    out = []
    for t in ts:
        if isinstance(t, dict) and t.get('host'):
            out.append(dict(t))
    return out


def masked_targets(settings):
    out = []
    for t in targets_of(settings):
        d = dict(t)
        if d.get('password'):
            d['password'] = '***'
            d['password_set'] = True
        if d.get('hy2_auth'):
            d['hy2_auth'] = '***'
            d['hy2_auth_set'] = True
        out.append(d)
    return out


def payload(settings):
    _load_state()
    tgs = []
    for t in targets_of(settings):
        name = t.get('name') or t.get('host')
        cur = dict(_state['targets'].get(name) or {})
        cur.pop('history', None)
        ab = _state['abtest'].get(name) or {}
        tgs.append({'cfg': {k: v for k, v in t.items() if k not in ('password', 'hy2_auth')},
                    'now': cur, 'abtest': ab,
                    'v6test': (_state.get('v6test') or {}).get(name) or {},
                    'running': bool(_state['running'].get(name))})
    return {'ok': True, 'ts': time.time(), 'enabled': bool(settings.get('vps_enabled')),
            'apply_enabled': bool(settings.get('vps_apply_enabled')),
            'abtest_enabled': bool(settings.get('vps_abtest_enabled')),
            'poll_min': int(settings.get('vps_poll_min') or 5),
            'test_mb': int(settings.get('vps_test_mb') or 10),
            'test_conc': int(settings.get('vps_test_conc') or 8),
            'proxy': settings.get('vps_proxy'),
            'proxy_v6': settings.get('vps_proxy_v6'),
            'windows': settings.get('vps_abtest_windows'),
            'cfg_targets': masked_targets(settings),
            'targets': tgs,
            'history': {k: (v[-12:] if isinstance(v, list) else v)
                        for k, v in (_state['meta'].get('ab_history') or {}).items()}}


def run_probe_all(settings):
    res = []
    for t in targets_of(settings):
        try:
            res.append(probe(t))
        except Exception as e:
            res.append({'name': t.get('name'), 'ok': False,
                        'error': '%s: %s' % (type(e).__name__, str(e)[:120])})
    return res


def _in_window(windows):
    now = _cst()
    for w in windows or []:
        try:
            h, m = [int(x) for x in str(w).split(':')[:2]]
            tgt = h * 60 + m
            cur = int(_cst()[:2]) * 60 + int(_cst()[3:5])
            if 0 <= cur - tgt <= 3:
                return True
        except Exception:
            continue
    return False


def _recover_pending(settings):
    """进程重启后把「改档改到一半」的目标恢复到原档（否则线上节点会停在测试档位）。"""
    pend = _state.get('pending_restore') or {}
    if not pend:
        return
    tg = {(t.get('name') or t.get('host')): t for t in targets_of(settings)}
    for name, orig in list(pend.items()):
        t = tg.get(name)
        if not t or not orig:
            pend.pop(name, None)
            continue
        ok, msg = set_bandwidth(t, int(orig))
        print('[vps] 恢复中断的改档 %s → %s mbps: %s' % (name, orig, ok), flush=True)
        if ok:
            pend.pop(name, None)
    _save_state()


def start_thread(get_settings, alert=None, log=print):
    """常驻线程：定时采集 + 窗口 A/B。"""
    _load_state()
    try:
        _recover_pending(get_settings() or {})
    except Exception as e:
        print('[vps] 恢复中断改档失败：%s: %s' % (type(e).__name__, e), flush=True)

    def loop():
        last_poll = 0.0
        last_ab_day = ''
        while True:
            try:
                s = get_settings() or {}
                if not s.get('vps_enabled'):
                    time.sleep(30)
                    continue
                iv = max(int(s.get('vps_poll_min') or 5), 1) * 60
                if time.time() - last_poll >= iv:
                    run_probe_all(s)
                    last_poll = time.time()
                if s.get('vps_abtest_enabled') and _in_window(s.get('vps_abtest_windows')):
                    key = _cst(fmt='%Y-%m-%d %H')
                    if key != last_ab_day:
                        for t in targets_of(s):
                            if (t.get('kind') or 'hy2') != 'hy2':
                                continue
                            try:
                                r = abtest(t, s.get('vps_proxy'), t.get('options') or [200, 300, 400, 500],
                                           mb=int(s.get('vps_test_mb') or 10),
                                           conc=int(s.get('vps_test_conc') or 8))
                                if alert and r.get('ok'):
                                    b = r.get('best') or {}
                                    alert('链路 A/B 完成 · %s' % t.get('name'),
                                          ['窗口 %s' % r.get('window'),
                                           '建议带宽 %s mbps（得分 %s）' % (b.get('up'), b.get('score')),
                                           '单流 %s / 并发 %s Mbps' % (b.get('single'), b.get('conc'))])
                            except Exception as e:
                                log('[vps] 窗口 A/B 异常 %s: %s' % (t.get('name'), e))
                        last_ab_day = key
            except Exception as e:
                log('[vps] 线程异常：%s: %s' % (type(e).__name__, e))
            time.sleep(30)

    th = threading.Thread(target=loop, daemon=True, name='vps-monitor')
    th.start()
    log('[vps] 链路监控线程已启动')
    return th

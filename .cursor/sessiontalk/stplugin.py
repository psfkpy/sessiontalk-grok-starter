#!/usr/bin/env python3
"""세션톡 플러그인 공통 부품 (세 엔진 공용 · 규격 spec/PROTOCOL.md v0.4 의 3·5·6·6A절).

정본은 `sessiontalk_plugin/common/stplugin.py` 하나다. 엔진 폴더(`claude/scripts/` 등)에는 이 파일의
**사본**을 둔다(플러그인 폴더는 단독 배포되어 common/ 을 import 할 수 없다). 사본은
`python3 sessiontalk_plugin/tools/sync_common.py` 로 만들고, 시험이 바이트 동일성을 단언한다.

역할 분담(규격 6A 머리말): 상태 기록·잠금·재시도·중복 제거·결속은 **이 파일**이 한다.
엔진 어댑터는 «네이티브 세션 식별 · 훅 입력/출력 · 수신 확인 수단»만 맡는다.

분리 규칙: 파이썬 표준 라이브러리만. 저장소의 다른 코드·바깥 꾸러미를 import 하지 않는다.
OS 중립: fcntl 등 POSIX 전용 모듈을 쓰지 않는다(잠금 = 배타 생성 파일).
비밀 규칙: 플러그인 토큰은 auth.json(0600)에서만 읽고, 어떤 반환값·로그·예외 문구·명령줄 인자·환경변수에도
싣지 않는다. 사람에게 보이는 모든 문자열은 scrub() 을 거친다.
"""
import contextlib
import hashlib
import json
import os
import re
import shutil
import socket
import sys
import time
import uuid

VERSION = "0.5.0"
SPEC_VERSION = "v0.5"
ENGINES = ("claude", "codex", "grok")

# 연결 코드(규격 2절): 본체는 stc_+24자로 발급한다. 플러그인은 넓게 받고, 이 밖의 입력은 본체에 보내지 않는다.
CODE_RE = re.compile(r"^stc_[A-Za-z0-9_-]{16,128}$")
KEY_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")     # 세션 키는 폴더 이름이 된다
DELIVERY_RE = re.compile(r"st:(d[0-9a-f]{12})")
_TOKEN_PAT = re.compile(r"stp_[A-Za-z0-9_\-]{4,}")
_CODE_PAT = re.compile(r"stc_[A-Za-z0-9_\-]{4,}")

DEFAULTS = {
    "version": 1,
    "base_url": "",
    "mirror": False,            # 6-2: 기본 off(세션톡에서 온 글의 답만 올린다)
    "consecutive_max": 8,       # 6-5
    "daily_max": 100,           # 6-5
    "wait_s": 25,               # 긴 대기(서버 poll.wait_s 와 작은 쪽)
    "http_timeout_s": 4.0,      # 짧은 호출 하나의 제한
    "stop_budget_s": 8.0,       # 턴 종료 훅 전체 예산
    "net_backoff_s": 30.0,      # 본체 장애 뒤 턴 종료 훅이 망을 건너뛰는 시간
    "retry_base_s": 1.0,        # 대기 스크립트 재시도 간격 시작값
    "retry_max_s": 30.0,
    "busy_stale_s": 900.0,      # «일하는 중» 표시가 이만큼 멈춰 있으면 끊긴 턴으로 본다(추정값)
    "offer_timeout_s": 600.0,   # 6A P-1: offered 가 이만큼 확인되지 않으면 pending 으로 되돌린다
    "offer_max": 3,             # 한 글을 넣어 보는 횟수. 넘으면 ack failed(unconfirmed)
    "companion_max_s": 3600.0,  # 넣은 글의 턴을 따라다니는 보조 프로세스의 최대 수명(0 = 띄우지 않음)
    "presence_every_s": 45.0,   # 조회를 쉬는 동안 «연결됨» 을 유지하려고 상태 알림을 보내는 간격(본체 90초 규칙)
    "hold_margin_s": 600.0,     # 본체가 알려 준 임대 만료(lease_until)까지 이만큼 남으면 holding 을 다시 보낸다
    "hold_unknown_s": 120.0,    # 임대 만료를 모를 때의 보수적 기준(본체 첫 임대 120초) — 이 절반마다 holding
    "idle_poll_s": 2.0,         # 수용량 0(일하는 중·넣지 못한 글 있음)일 때 대기 스크립트가 다시 보는 간격
    "fetch_limit": 1,           # 조회 limit(본체 확정: 플러그인은 1 기본)
    "weak_confirm": False,      # 간접 증거(WEAK_EVIDENCE)를 확인으로 받을지 — 실측 전에는 받지 않는다
    "waiter_max_s": 600000.0,   # 대기 스크립트 최대 수명(엔진 쪽 훅 제한보다 짧게)
    "done_keep": 50,            # inbox/done · outbox/sent 보관 개수(중복 제거는 여기에 기대지 않는다)
    "limits": {},               # claim 응답의 limits 를 그대로 저장(상수로 박지 않는다)
    "poll": {},
}
# claim 응답에 limits 가 없을 때만 쓰는 예비값(규격 v0.2 5-1 예시의 숫자). 정본은 항상 서버 응답이다.
FALLBACK_LIMITS = {"text_max_bytes": 16384, "parts_max": 16, "inbox_max_bytes": 4096}

NOTE_TEXT = "이 글은 세션톡에서 왔습니다. 답은 평소처럼 쓰면 세션톡으로 전달됩니다."

_SECRETS = set()
_OPENERS = {}


# ───────────────────────── 비밀 가림 ─────────────────────────
def scrub(value):
    """사람·로그로 나가는 문자열에서 토큰·연결 코드를 지운다."""
    s = value if isinstance(value, str) else str(value)
    for sec in list(_SECRETS):
        if sec and sec in s:
            s = s.replace(sec, "[가림]")
    s = _TOKEN_PAT.sub("[가림]", s)
    s = _CODE_PAT.sub("[코드]", s)
    return s


# ───────────────────────── 경로·파일 ─────────────────────────
def home():
    p = os.environ.get("SESSIONTALK_HOME")
    if not p:
        p = os.path.join(os.path.expanduser("~"), ".sessiontalk")
    return os.path.abspath(p)


def ensure_dir(path):
    os.makedirs(path, mode=0o700, exist_ok=True)
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass
    return path


def atomic_write(path, data, mode=0o600):
    """임시 파일 → fsync → rename (6A P-2). 폴더 0700·파일 0600."""
    ensure_dir(os.path.dirname(path))
    if isinstance(data, str):
        data = data.encode("utf-8")
    tmp = "%s.%d.%s.tmp" % (path, os.getpid(), uuid.uuid4().hex[:8])
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass
        try:
            os.chmod(tmp, mode)
        except OSError:
            pass
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def read_json(path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def write_json(path, obj):
    atomic_write(path, json.dumps(obj, ensure_ascii=False, sort_keys=True))


def _safe_name(value, limit=80):
    s = re.sub(r"[^A-Za-z0-9_-]", "_", str(value))[:limit]
    return s or "x"


def _list_json(folder):
    try:
        names = [n for n in os.listdir(folder) if n.endswith(".json")]
    except OSError:
        return []
    return [os.path.join(folder, n) for n in sorted(names)]


def _prune(folder, keep):
    files = _list_json(folder)
    for p in files[:max(0, len(files) - int(keep))]:
        try:
            os.unlink(p)
        except OSError:
            pass


# ───────────────────────── 잠금 (OS 중립) ─────────────────────────
def pid_alive(pid):
    """POSIX 에서만 판정한다. Windows 의 os.kill(pid, 0) 은 CTRL_C 를 보내므로 쓰지 않는다 → None(모름)."""
    if os.name != "posix":
        return None
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except (OSError, ValueError, TypeError):
        return None
    return True


class FileLock:
    """배타 생성(O_CREAT|O_EXCL) 파일 잠금.
    재인수 규칙(6A P-2): 잠금 파일에 주인 pid·난수(nonce)를 적는다. 주인 프로세스가 죽었거나(POSIX 에서만 판정)
    잠금 파일의 수정 시각(심박)이 stale_s 넘게 멈췄으면 다른 프로세스가 넘겨받는다."""

    def __init__(self, path, stale_s=30.0):
        self.path = path
        self.stale_s = float(stale_s)
        self.nonce = "%d-%s" % (os.getpid(), uuid.uuid4().hex[:10])
        self.held = False

    def _try_create(self):
        try:
            fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        except OSError:
            return False
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps({"pid": os.getpid(), "nonce": self.nonce, "ts": time.time()}))
        self.held = True
        return True

    def info(self):
        """(주인 정보, 살아 있나) — 잠금 파일이 없으면 (None, False)."""
        try:
            mtime = os.stat(self.path).st_mtime
        except OSError:
            return None, False
        meta = read_json(self.path, {})
        if not isinstance(meta, dict):
            meta = {}
        if pid_alive(meta.get("pid")) is False:
            return meta, False
        return meta, (time.time() - mtime) <= self.stale_s

    def _break_stale(self, judged):
        # 낡은 잠금을 고유 이름으로 옮긴 뒤, 옮긴 것이 «방금 낡았다고 본 그 잠금»인지 다시 확인한다.
        grave = "%s.stale.%s" % (self.path, uuid.uuid4().hex[:8])
        try:
            os.rename(self.path, grave)
        except OSError:
            return
        moved = read_json(grave, {})
        if isinstance(moved, dict) and moved.get("nonce") != judged.get("nonce"):
            try:    # 그 사이 다른 프로세스가 새로 잡은 잠금을 잘못 옮겼다 → 되돌린다
                if not os.path.exists(self.path):
                    os.rename(grave, self.path)
                    return
            except OSError:
                pass
        try:
            os.unlink(grave)
        except OSError:
            pass

    def acquire(self, timeout=0.0, poll=0.02):
        try:
            ensure_dir(os.path.dirname(self.path))
        except OSError:
            return False
        end = time.time() + max(0.0, timeout)
        while True:
            if self._try_create():
                return True
            meta, alive = self.info()
            if meta is not None and not alive:
                self._break_stale(meta)
                if self._try_create():
                    return True
            if time.time() >= end:
                return False
            time.sleep(poll)

    def heartbeat(self):
        if self.held:
            try:
                os.utime(self.path, None)
            except OSError:
                pass

    def release(self):
        if not self.held:
            return
        self.held = False
        meta = read_json(self.path, {})
        if isinstance(meta, dict) and meta.get("nonce") == self.nonce:
            try:
                os.unlink(self.path)
            except OSError:
                pass


@contextlib.contextmanager
def install_lock(timeout=3.0):
    """설치 전체 잠금 — auth.json·config.json 쓰기(6A P-4). 세 엔진 플러그인이 공유한다."""
    lk = FileLock(os.path.join(home(), "install.lock"), stale_s=30.0)
    ok = lk.acquire(timeout)
    try:
        yield ok
    finally:
        lk.release()


# ───────────────────────── 설정·인증 ─────────────────────────
def config_path():
    return os.path.join(home(), "config.json")


def _bundled_defaults():
    """플러그인 꾸러미에 든 기본값(엔진 폴더의 defaults.json — 규격 2절 «본체 주소»). 없으면 빈 dict."""
    here = os.path.dirname(os.path.abspath(__file__))
    for folder in (here, os.path.dirname(here)):
        d = read_json(os.path.join(folder, "defaults.json"), None)
        if isinstance(d, dict):
            return d
    return {}


def load_config():
    """우선순위: 환경변수 SESSIONTALK_BASE_URL > ~/.sessiontalk/config.json > 꾸러미 defaults.json > 내장 기본값."""
    cfg = dict(DEFAULTS)
    bundled = _bundled_defaults()
    if isinstance(bundled.get("base_url"), str):
        cfg["base_url"] = bundled["base_url"]
    stored = read_json(config_path(), {})
    if isinstance(stored, dict):
        cfg.update(stored)
    env_url = os.environ.get("SESSIONTALK_BASE_URL")
    if env_url:
        cfg["base_url"] = env_url
    cfg["base_url"] = str(cfg.get("base_url") or "").rstrip("/")
    return cfg


def save_config(**changes):
    with install_lock():
        stored = read_json(config_path(), {})
        if not isinstance(stored, dict):
            stored = {}
        stored.setdefault("version", 1)
        stored.update(changes)
        write_json(config_path(), stored)
        return stored


def install_id():
    """이 설치에서 한 번 만든 난수(6A P-4 · config.json 보관 · 비밀 아님 · [A-Za-z0-9_-]{16,64})."""
    stored = read_json(config_path(), {})
    if isinstance(stored, dict) and isinstance(stored.get("install_id"), str) and stored["install_id"]:
        return stored["install_id"]
    return ensure_config()["install_id"]


def ensure_config():
    """첫 활성화: config.json 이 없으면 꾸러미 기본 base_url 과 새 install_id 로 만든다(있으면 빠진 칸만 채운다)."""
    with install_lock():
        stored = read_json(config_path(), {})
        if not isinstance(stored, dict):
            stored = {}
        changed = False
        if not stored.get("install_id"):
            stored["install_id"] = "i" + uuid.uuid4().hex
            changed = True
        if "base_url" not in stored:
            stored["base_url"] = str(_bundled_defaults().get("base_url") or "")
            changed = True
        if "version" not in stored:
            stored["version"] = 1
            changed = True
        if changed:
            write_json(config_path(), stored)
        return stored


def _claim_current(code):
    """claims.json 에 지금 기록된 (claim_id, 가장 큰 보낸 번호)."""
    d = read_json(os.path.join(home(), "claims.json"), {})
    rec = d.get(hashlib.sha256(code.encode("utf-8")).hexdigest()[:32]) if isinstance(d, dict) else None
    if not isinstance(rec, dict):
        return None
    return rec.get("claim_id"), int(rec.get("next_seq") or 1) - 1


def limits_of(cfg):
    lim = dict(FALLBACK_LIMITS)
    got = cfg.get("limits")
    if isinstance(got, dict):
        for k, v in got.items():
            if isinstance(v, int) and not isinstance(v, bool) and v > 0:
                lim[k] = v
    return lim


def wait_of(cfg):
    w = cfg.get("wait_s", 25)
    poll = cfg.get("poll")
    if isinstance(poll, dict) and isinstance(poll.get("wait_s"), (int, float)):
        w = min(w, poll["wait_s"])
    return max(0.0, float(w))


def auth_path():
    return os.path.join(home(), "auth.json")


def _auth_raw():
    a = read_json(auth_path(), None)
    if not isinstance(a, dict) or not isinstance(a.get("token"), str) or not a["token"]:
        return None
    _SECRETS.add(a["token"])
    return a


def _token():
    """토큰 값. 이 모듈 안에서만 쓴다(HTTP 머리말). 바깥으로 돌려주지 않는다."""
    a = _auth_raw()
    return a["token"] if a else None


def _account(a):
    acct = a.get("account") if isinstance(a, dict) else None
    if isinstance(acct, dict):
        return str(acct.get("id") or ""), str(acct.get("name") or acct.get("id") or "?")
    return str(acct or ""), str(acct or "?")


def auth_info():
    """토큰 값을 뺀 인증 요약."""
    a = _auth_raw()
    if not a:
        return {"present": False}
    aid, name = _account(a)
    acct = a.get("account") if isinstance(a.get("account"), dict) else {}
    login = str(acct.get("login") or "")
    # 본체 v2(네이티브 로그인)는 claim 응답 account.login 에 로그인 아이디를 싣는다 — 다른 계정에 붙었는지 사용자가 알아채게
    # 연결 문구에 함께 보인다(이름은 사칭될 수 있어 아이디를 병기 · 세션톡 로그인 감사 v1 H-1/Q1·v2 Q10).
    shown = "%s(@%s)" % (name, login) if login and login != name else name
    return {"present": True, "account": scrub(shown), "account_id": scrub(aid), "login": scrub(login),
            "issued_at": a.get("issued_at")}


def current_binding():
    """지금 auth.json 의 결속 {base_url, account_id, install_id} (6A P-4). 토큰이 없으면 None."""
    a = _auth_raw()
    if not a:
        return None
    return {"base_url": str(a.get("base_url") or ""), "account_id": _account(a)[0],
            "install_id": str(a.get("install_id") or "")}


def auth_save(token, account, base_url, now=None):
    """토큰 저장(설치 전체 잠금 안). 잠금을 못 잡으면 쓰지 않고 OSError(호출부의 «저장 실패» 경로)."""
    _SECRETS.add(token)
    iid = install_id()
    with install_lock() as ok:
        if not ok:
            raise OSError("install lock")
        write_json(auth_path(), {"token": token, "account": account, "base_url": str(base_url).rstrip("/"),
                                 "install_id": iid, "issued_at": now if now is not None else time.time()})


def auth_clear():
    with install_lock():
        try:
            os.unlink(auth_path())
        except OSError:
            pass


def _claim_ticket(code, now=None):
    """claim 한 번에 쓸 (claim_id, claim_seq) 를 **보내기 전에** 로컬에 기록하고 돌려준다(6A 본체 확정표 v0.3).
    한 코드의 흐름에서 claim_id 는 고정, 시도마다 seq 가 1씩 오른다. 코드 자체는 적지 않고 해시만 적는다."""
    now = time.time() if now is None else now
    path = os.path.join(home(), "claims.json")
    key = hashlib.sha256(code.encode("utf-8")).hexdigest()[:32]
    with install_lock():
        d = read_json(path, {})
        if not isinstance(d, dict):
            d = {}
        d = {k: v for k, v in d.items() if isinstance(v, dict) and now - float(v.get("ts") or 0) < 86400}
        rec = d.get(key) or {"claim_id": "c" + uuid.uuid4().hex, "next_seq": 1, "ts": now}
        seq = int(rec.get("next_seq") or 1)
        rec["next_seq"] = seq + 1
        d[key] = rec
        write_json(path, d)
        return rec["claim_id"], seq


# ───────────────────────── HTTP (urllib) ─────────────────────────
def _err(code, message, status=0):
    return {"ok": False, "code": code, "message": scrub(message), "status": status}


ERR_TEXT = {
    "no_base_url": "세션톡 본체 주소가 설정되지 않았습니다(config.json 의 base_url)",
    "insecure_url": "세션톡 본체 주소는 https 여야 합니다",
    "no_token": "이 컴퓨터는 아직 세션톡에 연결되지 않았습니다 — /sessiontalk <연결 코드>",
    "timeout": "세션톡 본체가 제때 답하지 않았습니다",
    "network": "세션톡 본체에 연결하지 못했습니다",
    "bad_response": "세션톡 본체의 답을 읽지 못했습니다",
    "schema": "연결 코드 형식이 아닙니다",
    "code_invalid": "없는 연결 코드입니다",
    "code_expired": "연결 코드의 수명이 끝났습니다 — 세션톡 화면에서 새 코드를 받으세요",
    "code_used": "이미 사용한 연결 코드입니다 — 세션톡 화면에서 새 코드를 받으세요",
    "claim_stale": "이 연결 시도보다 새 시도가 이미 처리됐습니다 — 새 연결 코드로 다시 시도하세요",
    "token_revoked": "새 연결 코드가 필요합니다 — 세션톡 화면에서 코드를 받아 /sessiontalk <연결 코드>",
    "unauthorized": "플러그인 토큰이 유효하지 않습니다 — 새 연결 코드로 /sessiontalk <연결 코드>",
    "needs_relink": "이 세션은 다른 계정·주소로 등록돼 있습니다 — /sessiontalk 로 다시 등록하세요",
    "bad_session": "세션 번호를 알 수 없습니다",
    "not_registered": "이 세션은 세션톡에 등록되지 않았습니다 — /sessiontalk <연결 코드>",
}
# 플러그인은 연결 코드를 해시로만 적어 둔다 → 스스로 다시 보낼 수 없다. 사용자가 같은 코드를 다시 입력하면
# 해시가 맞는 기록의 claim_id·다음 claim_seq 로 이어 간다(자동 복구가 아니다).
RETRY_SAME_CODE = "연결을 마치려면 같은 연결 코드를 한 번 더 입력하세요(600초 안)"
USAGE = "세션톡: 사용법 /sessiontalk [<연결 코드>|status|on|off|leave]"


def explain(resp, cfg=None):
    """오류 응답 → 사람용 한 줄(토큰·코드 없음)."""
    code = str(resp.get("code") or "error")
    if code == "sessions_limit":
        n = resp.get("limit")
        if not isinstance(n, int):
            n = limits_of(cfg or {}).get("sessions_max")
        n_txt = ("%d개" % n) if isinstance(n, int) else "한도"
        return ("등록할 수 있는 세션 수(%s)를 넘었습니다 — 세션톡 화면에서 다른 세션을 해제하거나 "
                "그 세션에서 /sessiontalk leave" % n_txt)
    if code in ERR_TEXT:
        return ERR_TEXT[code]
    if int(resp.get("status") or 0) >= 500:
        return "세션톡 본체가 지금 답하지 못합니다(%d)" % int(resp["status"])
    msg = scrub(str(resp.get("message") or "")).strip().replace("\n", " ")[:200]
    return "%s(%s)" % (msg, scrub(code)) if msg else scrub(code)


def _caps(capabilities):
    """세션 능력 신고(5절 본체 확정). idle_receive = 쉬는 창에서도 글을 받을 수단이 있는가. 빠지면 본체는 false 로 본다."""
    c = capabilities if isinstance(capabilities, dict) else {}
    return {"idle_receive": bool(c.get("idle_receive", False))}


def is_net_error(resp):
    return (not resp.get("ok")) and (resp.get("code") in ("timeout", "network", "bad_response")
                                     or int(resp.get("status") or 0) >= 500)


class Api:
    """규격 5절 호출. 모든 메서드는 dict 를 돌려준다: 성공 {ok:True,…,status} · 실패 {ok:False, code, message, status}.
    토큰이 붙는 호출은 **auth.json 에 적힌 base_url** 로만 간다(토큰은 받은 주소에 묶인다 — 설정의 주소가 바뀌어도
    다른 호스트로 토큰이 나가지 않는다). claim 만 설정(config/env)의 base_url 을 쓴다."""

    MAX_BODY = 4 * 1024 * 1024

    def __init__(self, cfg=None):
        self.cfg = cfg if cfg is not None else load_config()
        self.cfg_base = str(self.cfg.get("base_url") or "").rstrip("/")
        self.timeout = float(self.cfg.get("http_timeout_s", 4.0))

    def _open(self, req, timeout, loopback):
        import urllib.request

        if loopback not in _OPENERS:
            class _NoRedirect(urllib.request.HTTPRedirectHandler):
                # 다른 주소로 넘어가면 Authorization 머리말이 따라간다 → 넘어가지 않는다.
                def redirect_request(self, *a, **k):
                    return None
            if loopback:
                # 127.0.0.1(가짜 본체) 전용: 프록시를 거치지 않고, TLS 준비(느림)를 하지 않는다.
                op = urllib.request.OpenerDirector()
                for h in (urllib.request.ProxyHandler({}), urllib.request.HTTPHandler(),
                          urllib.request.HTTPDefaultErrorHandler(), _NoRedirect(),
                          urllib.request.HTTPErrorProcessor()):
                    op.add_handler(h)
            else:
                op = urllib.request.build_opener(_NoRedirect())
            _OPENERS[loopback] = op
        return _OPENERS[loopback].open(req, timeout=timeout)

    def _call(self, method, path, body=None, query=None, timeout=None, auth=True, base=None):
        import http.client
        import urllib.error
        import urllib.parse
        import urllib.request

        tok = None
        if auth:
            a = _auth_raw()
            if not a:
                return _err("no_token", ERR_TEXT["no_token"])
            tok = a["token"]
            if base is None:
                base = str(a.get("base_url") or "").rstrip("/") or self.cfg_base
        elif base is None:
            base = self.cfg_base
        if not base:
            return _err("no_base_url", ERR_TEXT["no_base_url"])
        try:
            parts = urllib.parse.urlsplit(base)
        except ValueError:
            return _err("no_base_url", ERR_TEXT["no_base_url"])
        loopback = (parts.hostname or "") in ("127.0.0.1", "localhost", "::1")
        if parts.scheme != "https" and not (parts.scheme == "http" and loopback):
            return _err("insecure_url", ERR_TEXT["insecure_url"])
        url = base + path
        if query:
            url += "?" + urllib.parse.urlencode(query)
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Accept", "application/json")
        req.add_header("User-Agent", "sessiontalk-plugin/" + VERSION)
        if data is not None:
            req.add_header("Content-Type", "application/json; charset=utf-8")
        if tok:
            req.add_header("Authorization", "Bearer " + tok)
        t = self.timeout if timeout is None else max(0.05, float(timeout))
        status = 0
        try:
            try:
                with self._open(req, t, loopback) as r:
                    status = getattr(r, "status", 200)
                    raw = r.read(self.MAX_BODY)
            except urllib.error.HTTPError as e:
                status = e.code
                try:
                    raw = e.read(self.MAX_BODY)
                except Exception:
                    raw = b""
        except (socket.timeout, TimeoutError):
            return _err("timeout", ERR_TEXT["timeout"])
        except urllib.error.URLError as e:
            if isinstance(getattr(e, "reason", None), (socket.timeout, TimeoutError)):
                return _err("timeout", ERR_TEXT["timeout"])
            return _err("network", ERR_TEXT["network"])
        except (OSError, http.client.HTTPException, ValueError):
            return _err("network", ERR_TEXT["network"])
        try:
            d = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            d = None
        if not isinstance(d, dict):
            if status >= 400:
                return _err("http_%d" % status, "본체 오류 %d" % status, status)
            return _err("bad_response", ERR_TEXT["bad_response"], status)
        if status >= 400 or not d.get("ok"):
            out = _err(str(d.get("code") or ("http_%d" % status)), str(d.get("message") or "")[:300], status)
            if "limit" in d:
                out["limit"] = d["limit"]
            return out
        d["status"] = status
        return d

    @staticmethod
    def _q(tag):
        import urllib.parse
        return urllib.parse.quote(str(tag), safe="")

    def claim(self, code, engine, session_key, label, host, cwd_name, claim_id=None, claim_seq=1, capabilities=None):
        body = {"code": code, "engine": engine, "session_key": session_key, "label": label,
                "host": host, "cwd_name": cwd_name, "plugin_version": VERSION,
                "capabilities": _caps(capabilities)}
        # 6A 본체 규칙: install_id·claim_id 는 필수([A-Za-z0-9_-]{16,64}). 빠지면 schema(코드는 소진되지 않는다).
        body["install_id"] = install_id()
        body["claim_id"] = claim_id or ("c" + uuid.uuid4().hex)
        body["claim_seq"] = int(claim_seq)
        a = _auth_raw()
        # 5-1: 토큰이 이미 있으면 반드시 Bearer 로 붙인다(본체가 기존 토큰을 같은 처리 안에서 폐기).
        # 단 그 토큰을 받은 주소와 지금 claim 하는 주소가 같을 때만 — 다른 호스트로 토큰을 보내지 않는다.
        same = bool(a) and str(a.get("base_url") or "").rstrip("/") == self.cfg_base
        return self._call("POST", "/claim", body, auth=same, base=self.cfg_base)

    def register(self, engine, session_key, label, host, cwd_name, capabilities=None):
        return self._call("POST", "/sessions", {"engine": engine, "session_key": session_key, "label": label,
                                                "host": host, "cwd_name": cwd_name,
                                                "capabilities": _caps(capabilities)})

    def inbox(self, tag, after, wait, limit=1):
        q = {"wait": ("%g" % max(0.0, float(wait))), "after": str(after or ""), "limit": str(int(limit))}
        return self._call("GET", "/sessions/%s/inbox" % self._q(tag), query=q, timeout=float(wait) + self.timeout)

    def ack(self, tag, ids, state="delivered", reason=None, timeout=None, offers=None):
        """offers = {id: offer_id}(v0.5 선택 칸 — 조회 응답의 회차 id 를 그대로 돌려준다). 없으면 v0.4 동작."""
        body = {"ids": list(ids), "state": state}
        if reason:
            body["reason"] = reason
        if offers:
            body["offers"] = dict(offers)
        return self._call("POST", "/sessions/%s/ack" % self._q(tag), body, timeout=timeout)

    def outbox(self, tag, payload, timeout=None):
        return self._call("POST", "/sessions/%s/outbox" % self._q(tag), payload, timeout=timeout)

    def status(self, tag, state, timeout=None, **extra):
        body = {"state": state, "ts": time.time()}
        body.update(extra)
        return self._call("POST", "/sessions/%s/status" % self._q(tag), body, timeout=timeout)

    def delete(self, tag):
        return self._call("DELETE", "/sessions/%s" % self._q(tag))


# ───────────────────────── 세션 폴더·state.json ─────────────────────────
class Session:
    """sessions/<engine>/<세션 키>/ — 등록되지 않은 세션에서는 폴더를 만들지 않는다(훅의 즉시 무동작 경로)."""

    LOCK_TIMEOUT = 3.0      # 소비 잠금을 기다리는 최대 시간(초)

    def __init__(self, engine, key):
        if engine not in ENGINES:
            raise ValueError("engine")
        if not isinstance(key, str) or not KEY_RE.match(key):
            raise ValueError("session_key")
        self.engine = engine
        self.key = key
        self.dir = os.path.join(home(), "sessions", engine, key)
        self.state_path = os.path.join(self.dir, "state.json")
        self.inbox_dir = os.path.join(self.dir, "inbox")
        self.done_dir = os.path.join(self.inbox_dir, "done")
        self.outbox_dir = os.path.join(self.dir, "outbox")
        self.sent_dir = os.path.join(self.outbox_dir, "sent")
        self.dead_dir = os.path.join(self.outbox_dir, "dead")
        self.log_path = os.path.join(self.dir, "log.jsonl")
        self._lk = None
        self._depth = 0

    def state(self):
        st = read_json(self.state_path, None)
        return st if isinstance(st, dict) else None

    def active(self):
        st = self.state()
        return bool(st and st.get("tag") and st.get("enabled"))

    def make_dirs(self):
        for d in (self.dir, self.inbox_dir, self.done_dir, self.outbox_dir, self.sent_dir):
            ensure_dir(d)

    @contextlib.contextmanager
    def locked(self, timeout=None):
        """세션 폴더의 **소비 잠금**(6A P-2) — 훅·대기 스크립트·재시작한 프로세스가 공유한다.
        같은 프로세스 안에서는 다시 들어갈 수 있다. yield 값 = 잠금을 쥐었나."""
        if self._depth > 0:
            self._depth += 1
            try:
                yield self._lk is not None
            finally:
                self._depth -= 1
            return
        lk = FileLock(os.path.join(self.dir, "lock"), stale_s=30.0)
        ok = lk.acquire(self.LOCK_TIMEOUT if timeout is None else timeout)
        self._lk = lk if ok else None
        self._depth = 1
        try:
            yield ok
        finally:
            self._depth = 0
            self._lk = None
            lk.release()

    def update(self, fn=None, **changes):
        """state.json 읽기→고치기→쓰기(소비 잠금 안). 반환: 쓴 상태 dict.
        ★잠금을 못 잡으면 **아무것도 바꾸지 않고 None** 을 돌려준다(조용한 성공 금지 — 호출부가 다음 기회에 다시)."""
        with self.locked() as held:
            if not held:
                self.log("lock_fail", op="update")
                return None
            st = self.state() or {}
            if fn is not None:
                fn(st)
            st.update(changes)
            write_json(self.state_path, st)
            return st

    def log(self, event, **fields):
        """사건 기록. 본문 전문·토큰을 싣지 않는다(호출부는 길이·번호만 넘긴다)."""
        rec = {"ts": round(time.time(), 3), "ev": str(event)}
        for k, v in fields.items():
            rec[k] = v if isinstance(v, (int, float, bool)) or v is None else scrub(str(v))[:200]
        try:
            ensure_dir(self.dir)
            try:
                if os.path.getsize(self.log_path) > 1024 * 1024:
                    os.replace(self.log_path, self.log_path + ".1")
            except OSError:
                pass
            fd = os.open(self.log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        except OSError:
            pass


def binding_ok(sess, st=None):
    """세션이 등록될 때의 결속과 지금 auth.json 의 결속이 같고, 설정의 본체 주소도 그대로인가(6A P-4)."""
    st = st if st is not None else (sess.state() or {})
    cur = current_binding()
    return bool(cur) and st.get("binding") == cur and load_config()["base_url"] == cur["base_url"]


def ensure_bound(sess):
    """망 호출 직전 확인. 다르면 보내지 않고 needs_relink 로 표시한다."""
    st = sess.state() or {}
    if binding_ok(sess, st):
        return True
    if not st.get("needs_relink"):
        sess.update(needs_relink=True)
        sess.log("needs_relink")
    return False


# ───────────────────────── 받기: 저장·커서·중복 제거 (6A P-2) ─────────────────────────
def _valid_msg(m):
    return isinstance(m, dict) and isinstance(m.get("id"), str) and m["id"] and isinstance(m.get("text"), str)


def _seq(m):
    s = m.get("seq") if isinstance(m, dict) else None
    return s if isinstance(s, int) and not isinstance(s, bool) and s > 0 else None


def _queue_ack(st, mid, state, reason=None, offer_id=None):
    """ack 하나를 내구 대기열에 적는다. offer_id = 그 ack 가 가리키는 제공 회차(v0.5 — 있으면 offers 칸으로 나간다)."""
    pend = [a for a in (st.get("ack_pending") or []) if isinstance(a, dict) and a.get("id") != mid]
    rec = {"id": mid, "state": state}
    if reason:
        rec["reason"] = reason
    if isinstance(offer_id, str) and offer_id:
        rec["offer_id"] = offer_id
    pend.append(rec)
    st["ack_pending"] = pend[-500:]


def _settle(st, mid, seq, result):
    """글 하나의 처리가 끝났다(delivered|failed). 확인된 연속 seq 를 전진시킨다."""
    settled = st.get("settled")
    if not isinstance(settled, dict):
        settled = {}
    settled[mid] = {"seq": seq, "r": result}
    through = int(st.get("confirmed_through") or 0)
    by_seq = {v.get("seq"): k for k, v in settled.items() if isinstance(v, dict) and isinstance(v.get("seq"), int)}
    while (through + 1) in by_seq:
        through += 1
    for k in [k for k, v in settled.items() if isinstance(v.get("seq"), int) and v["seq"] <= through]:
        del settled[k]
    if len(settled) > 2000:     # seq 없는 글만 여기에 쌓인다
        for k in list(settled)[:len(settled) - 2000]:
            del settled[k]
    st["settled"] = settled
    st["confirmed_through"] = through


def _settled_result(st, m):
    """이미 처리가 끝난 글이면 그 결과('delivered'|'failed'), 아니면 None."""
    seq = _seq(m)
    if seq is not None and seq <= int(st.get("confirmed_through") or 0):
        return "delivered"
    rec = (st.get("settled") or {}).get(m["id"])
    return rec.get("r") if isinstance(rec, dict) else None


def _num(v):
    return float(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def lease_valid(hold, now, cfg=None):
    """그 글의 본체 임대가 지금 살아 있다고 **확인된** 상태인가. 본체가 준 만료 시각(lease_until)이 있으면 그것으로,
    없으면(모름) 마지막 확인 시각에서 hold_unknown_s(120초) 안일 때만. 연장이 거부됐거나 응답을 못 받았으면 False."""
    if not isinstance(hold, dict) or not hold.get("ok"):
        return False
    lea = _num(hold.get("lease_until"))
    if lea is not None:
        return now < lea
    return now - float(hold.get("at") or 0) < float((cfg or DEFAULTS).get("hold_unknown_s", 120.0))


def _hold_due(hold, now, cfg):
    """지금 holding 을 (다시) 보내야 하나."""
    if not isinstance(hold, dict):
        return True
    unknown = float(cfg.get("hold_unknown_s", 120.0))
    if not hold.get("ok"):
        # 응답을 못 받았으면 다음 기회에 바로, 거부됐으면 드문드문(되풀이해도 답이 같다)
        return hold.get("refused") == "no_response" or now - float(hold.get("at") or 0) >= unknown
    lea = _num(hold.get("lease_until"))
    if lea is not None:
        return lea - now <= float(cfg.get("hold_margin_s", 600.0))
    return now - float(hold.get("at") or 0) >= unknown / 2.0


def _offer_of(m):
    """조회 응답 글의 제공 회차 id(v0.5 offer_id). 없거나 형식이 틀리면 None(v0.4 본체)."""
    v = m.get("offer_id") if isinstance(m, dict) else None
    return v[:120] if isinstance(v, str) and v else None


def inbox_store(sess, messages, cursor=None, now=None):
    """응답의 messages **전부**를 파일로 저장(fsync+rename)한 **뒤** 커서를 옮긴다(6A P-2). 소비 잠금 안.
    반환 {"ok", "new": [id…], "dup": n, "bad": n} — 잠금을 못 잡으면 ok False(아무것도 하지 않음)."""
    out = {"ok": False, "new": [], "dup": 0, "bad": 0}
    now = time.time() if now is None else now
    msgs = messages if isinstance(messages, list) else []
    with sess.locked() as held:
        if not held:
            return out
        sess.make_dirs()
        st = sess.state() or {}
        stored = st.get("stored") if isinstance(st.get("stored"), dict) else {}
        hold = st.get("hold") if isinstance(st.get("hold"), dict) else {}

        def note_lease(m):
            # 조회 응답의 글마다 실리는 임대 만료 시각(본체 확정 칸). 없으면 «모름» 으로 적는다(추정하지 않는다).
            lea = _num(m.get("lease_until"))
            hold[m["id"]] = {"ok": True, "at": now, "lease_until": lea, "known": lea is not None, "src": "inbox"}
        n = int(st.get("recv_seq") or 0)
        ordered = sorted(msgs, key=lambda m: _seq(m) or 0)      # 안정 정렬
        for m in ordered:
            if not _valid_msg(m):
                out["bad"] += 1
                if isinstance(m, dict) and isinstance(m.get("id"), str) and m["id"]:
                    _queue_ack(st, m["id"], "failed", "schema", _offer_of(m))
                continue
            mid = m["id"]
            res = _settled_result(st, m)
            if res:                         # 이미 끝난 글이 다시 왔다 → 버리고 ack 를 다시 보낸다
                out["dup"] += 1
                _queue_ack(st, mid, res, None if res == "delivered" else "unconfirmed", _offer_of(m))
                continue
            if mid in stored:               # 이미 받아 둔 글(pending/offered) — 본체가 다시 임대했다(새 회차)
                out["dup"] += 1
                note_lease(m)
                info = stored[mid]
                info["offer_id"] = _offer_of(m)
                if info.pop("failed_wait", None):
                    # 한도 미만 failed 뒤 본체가 다시 줬다(v0.5 Q13) → 다시 넣는다. 같은 글이 세션에 여러 번 들어가는 것을
                    # 줄이려고 이번 회차에는 한 번만 넣어 본다(attempts = offer_max-1).
                    att = st.get("attempts") if isinstance(st.get("attempts"), dict) else {}
                    att[mid] = max(0, int(load_config().get("offer_max", 3)) - 1)
                    st["attempts"] = att
                continue
            n += 1
            name = "%020d-%s.json" % (n, _safe_name(mid))
            note_lease(m)
            body = {k: v for k, v in m.items() if k not in ("lease_until", "offer_id")}    # 파일은 규격 3절 모양 그대로
            write_json(os.path.join(sess.inbox_dir, name), body)     # fsync + rename
            stored[mid] = {"file": name, "seq": _seq(m), "offer_id": _offer_of(m)}
            out["new"].append(mid)
        st["stored"] = stored
        st["hold"] = {k: v for k, v in hold.items() if k in stored}
        st["recv_seq"] = n
        if isinstance(cursor, str) and cursor:
            st["cursor"] = cursor           # 저장이 끝난 뒤에만
        write_json(sess.state_path, st)
        out["ok"] = True
    if out["new"] or out["dup"] or out["bad"]:
        sess.log("inbox_recv", new=len(out["new"]), dup=out["dup"], bad=out["bad"])
    return out


def has_capacity(sess, st=None, now=None):
    """조회해도 되는가(본체 확정 «수용량»): 로컬에 아직 끝나지 않은 글(넣지 못했거나 확인을 기다리는 글)이 있으면 0.
    단 그 글의 본체 임대가 끝났거나 연장이 거부된 것으로 기록돼 있으면 조회를 연다 — 본체가 그 글을 다시 주어야
    (재임대) 넣을 수 있기 때문이다."""
    st = st if st is not None else (sess.state() or {})
    now = time.time() if now is None else now
    stored = st.get("stored") if isinstance(st.get("stored"), dict) else {}
    hold = st.get("hold") if isinstance(st.get("hold"), dict) else {}
    return not any(lease_valid(hold.get(mid), now) for mid, v in stored.items()
                   if not (isinstance(v, dict) and v.get("failed_wait")))


def inbox_fetch(sess, api, wait=0.0, force=False, now=None):
    """본체에서 받을 글을 가져와 inbox/ 에 저장하고 **곧바로 ack holding** 을 보낸다(세션에 넣지는 않는다).
    limit=1 로 한 건씩 받고, 로컬에 끝나지 않은 글이 있으면 조회하지 않는다(수용량 0 — force 는 시험·복구용).
    «세션이 일하는 중이면 조회하지 않는다»는 호출부(대기 스크립트)가 지킨다. wait=0 은 엿보기(5-3)."""
    st = sess.state()
    if not st or not st.get("tag"):
        return {"ok": False, "code": "not_registered", "new": 0}
    if not ensure_bound(sess):
        return {"ok": False, "code": "needs_relink", "new": 0}
    if not force and not has_capacity(sess, st, now):
        return {"ok": True, "new": 0, "skipped": "capacity"}
    r = api.inbox(st["tag"], st.get("cursor"), wait, limit=int(api.cfg.get("fetch_limit", 1) or 1))
    if not r.get("ok"):
        if r.get("code") == "token_revoked":
            sess.update(needs_relink=True)
        sess.log("inbox_fail", code=r.get("code"), status=r.get("status"))
        return {"ok": False, "code": r.get("code"), "status": r.get("status"), "new": 0, "resp": r}
    stored = inbox_store(sess, r.get("messages"), r.get("cursor"), now)
    if stored["new"] or stored["dup"] or stored["bad"]:
        ack_flush(sess, api, now=now)       # 로컬 저장 직후 holding(+ 다시 온 글의 ack 재전송)
    return {"ok": True, "new": len(stored["new"]), "more": bool(r.get("more"))}


def _pending_ids(st):
    """아직 세션에 넣지 않았고 지금 offered 도 아닌 글 id — 받은 순서."""
    stored = st.get("stored") if isinstance(st.get("stored"), dict) else {}
    open_d = (st.get("deliveries") or {}).get(st.get("open_delivery") or "")
    busy_mid = open_d.get("msg_id") if isinstance(open_d, dict) and not open_d.get("confirmed_at") else None
    items = sorted(((v.get("file", ""), k) for k, v in stored.items()
                    if isinstance(v, dict) and not v.get("failed_wait")))     # 재제공 대기 글은 본체가 다시 줄 때까지 넣지 않는다
    return [k for _, k in items if k != busy_mid]


def inbox_count(sess):
    return len(_pending_ids(sess.state() or {}))


def _clean(value, limit=80):
    s = "".join(ch if ch.isprintable() else " " for ch in str(value or ""))
    s = " ".join(s.split()).replace("[", "(").replace("]", ")")
    return s[:limit] or "?"


def format_injection(msg, delivery_id):
    """규격 6-3 — 세션에 넣는 글(세 엔진 동일 문자열). 둘째 줄 끝에 확인 표지 st:<delivery_id>."""
    room = msg.get("room") if isinstance(msg.get("room"), dict) else {}
    frm = msg.get("from") if isinstance(msg.get("from"), dict) else {}
    kind = "user" if frm.get("kind") == "user" else _clean(frm.get("engine") or "session", 20)
    return "[세션톡 · %s · %s(%s)] %s\n(%s · st:%s)" % (
        _clean(room.get("name")), _clean(frm.get("name")), kind, msg.get("text", ""), NOTE_TEXT, delivery_id)


# ───────────────────────── 상한 (6-5) ─────────────────────────
def _day(now):
    return time.strftime("%Y-%m-%d", time.gmtime(now))


def caps_check(st, cfg, now=None):
    """상한에 닿았으면 'consecutive' | 'daily', 아니면 None."""
    now = time.time() if now is None else now
    daily = int(st.get("daily") or 0) if st.get("day") == _day(now) else 0
    if int(st.get("consecutive") or 0) >= int(cfg.get("consecutive_max", 8)):
        return "consecutive"
    if daily >= int(cfg.get("daily_max", 100)):
        return "daily"
    return None


def caps_bump(st, now=None):
    now = time.time() if now is None else now
    if st.get("day") != _day(now):
        st["day"] = _day(now)
        st["daily"] = 0
    st["daily"] = int(st.get("daily") or 0) + 1
    st["consecutive"] = int(st.get("consecutive") or 0) + 1


def cap_message(kind, cfg, pending):
    if kind == "daily":
        head = "하루 자동 턴 상한(%d)" % int(cfg.get("daily_max", 100))
    else:
        head = "연속 자동 턴 상한(%d)" % int(cfg.get("consecutive_max", 8))
    return "세션톡: %s에 닿아 자동 전달을 멈췄습니다. 받은 글 %d건 대기 중 — 이 창에 직접 입력하면 이어집니다." % (
        head, pending)


def turn_busy(st, cfg, now=None):
    """세션이 지금 턴을 돌리는 중인가(훅이 남긴 표시 기준). 표시·세션 기록이 오래 멈춰 있으면 끊긴 턴으로 본다."""
    now = time.time() if now is None else now
    # 턴 종료 훅이 처리 중이면(올리기·엿보기·다음 글 넣기) 대기 스크립트는 끼어들지 않는다 — 턴 끝의 주입은 훅의 몫.
    if 0 <= now - float(st.get("stop_ts") or 0) < float(cfg.get("stop_budget_s", 8.0)) + 2.0:
        return True
    if not st.get("turn_active"):
        return False
    last = float(st.get("turn_ts") or 0)
    tp = st.get("transcript_path")
    if isinstance(tp, str) and tp:
        try:
            last = max(last, os.stat(tp).st_mtime)
        except OSError:
            pass
    return (now - last) <= float(cfg.get("busy_stale_s", 900))


# ───────────────────────── 전달 3단계: pending → offered → confirmed (6A P-1·P-3) ─────────────────────────
def offer_next(sess, cfg, via, now=None):
    """받은 글 한 건을 «넣기 시도(offered)»로 옮기고 넣을 글(6-3)을 돌려준다. 상태를 **먼저 내구 기록**한 뒤 돌려주므로
    호출자가 출력 전에 죽으면 그 글은 offered 로 남았다가 시간이 지나 pending 으로 돌아온다.
    반환 {"text", "delivery_id", "msg_id"} 또는 {"text": None, "reason": "none|locked|waiting_confirm|capped",
    "capped": 종류|None, "pending": n}."""
    now = time.time() if now is None else now
    with sess.locked() as held:
        if not held:
            return {"text": None, "reason": "locked", "capped": None, "pending": 0}
        st = sess.state() or {}
        deliveries = st.get("deliveries") if isinstance(st.get("deliveries"), dict) else {}
        open_d = deliveries.get(st.get("open_delivery") or "")
        if isinstance(open_d, dict) and not open_d.get("confirmed_at"):
            return {"text": None, "reason": "waiting_confirm", "capped": None, "pending": len(_pending_ids(st))}
        pend = _pending_ids(st)
        if not pend:
            return {"text": None, "reason": "none", "capped": None, "pending": 0}
        cap = caps_check(st, cfg, now)
        if cap:
            return {"text": None, "reason": "capped", "capped": cap, "pending": len(pend)}
        # 본체 임대가 살아 있다고 확인된 글만 넣는다. 연장이 거부됐거나(hold_limit 등) 응답을 확인하지 못한 글은
        # 넣지 않고 파일로 남긴다 — 본체가 다시 줄 때(재임대) 넣는다. 그런 글이 뒤의 글을 막지는 않는다.
        hold = st.get("hold") if isinstance(st.get("hold"), dict) else {}
        ready = [m for m in pend if lease_valid(hold.get(m), now, cfg)]
        if not ready:
            return {"text": None, "reason": "hold_unconfirmed", "capped": None, "pending": len(pend)}
        mid = ready[0]
        info = st["stored"][mid]
        msg = read_json(os.path.join(sess.inbox_dir, info.get("file", "")), None)
        if not _valid_msg(msg):
            st["stored"].pop(mid, None)
            _settle(st, mid, info.get("seq"), "failed")
            _queue_ack(st, mid, "failed", "unreadable", info.get("offer_id"))
            write_json(sess.state_path, st)
            return {"text": None, "reason": "none", "capped": None, "pending": len(pend) - 1}
        room = msg.get("room") if isinstance(msg.get("room"), dict) else {}
        did = "d" + uuid.uuid4().hex[:12]
        attempts = st.get("attempts") if isinstance(st.get("attempts"), dict) else {}
        attempts[mid] = int(attempts.get(mid) or 0) + 1
        deliveries[did] = {"delivery_id": did, "msg_id": mid, "room": room.get("id"), "via": via,
                           "offered_at": now, "confirmed_at": None, "attempt": attempts[mid],
                           "offer_id": info.get("offer_id")}
        for old in sorted(deliveries, key=lambda k: deliveries[k].get("offered_at") or 0)[:-50]:
            del deliveries[old]
        st.update(deliveries=deliveries, attempts=attempts, open_delivery=did, turn_origin=did,
                  turn_active=True, turn_ts=now)
        caps_bump(st, now)
        write_json(sess.state_path, st)
    sess.log("offer", id=mid, delivery=did, via=via, attempt=attempts[mid],
             bytes=len(msg["text"].encode("utf-8")))
    return {"text": format_injection(msg, did), "delivery_id": did, "msg_id": mid}


def open_deliveries(sess):
    """아직 확인되지 않은(offered) delivery 목록 — 어댑터가 수신 증거를 찾을 대상. 이미 끝난 글의 것은 빠진다.
    각 항목에 text(넣은 글 전문 — 증거와 정확히 대조할 값)·current(지금 열려 있는 시도)·origin(이번 턴을 연 시도)."""
    st = sess.state() or {}
    stored = st.get("stored") if isinstance(st.get("stored"), dict) else {}
    out = []
    for d in (st.get("deliveries") or {}).values():
        if isinstance(d, dict) and not d.get("confirmed_at") and d.get("msg_id") in stored:
            msg = read_json(os.path.join(sess.inbox_dir, stored[d["msg_id"]].get("file", "")), None)
            if not _valid_msg(msg):
                continue
            out.append(dict(d, text=format_injection(msg, d["delivery_id"]),
                            current=(d.get("delivery_id") == st.get("open_delivery")),
                            origin=(d.get("delivery_id") == st.get("turn_origin"))))
    return sorted(out, key=lambda d: d.get("offered_at") or 0)


# 수신 증거의 이름(6A P-1). 강한 증거 = 넣은 글과 **정확히 같은 입력**을 엔진이 받았다는 기록.
# 약한 증거 = 정황(그 턴이 우리 글로 이어졌을 것) — 설정 weak_confirm 이 켜져 있을 때만 받는다. 그 밖의 이름은 거부한다.
# engine_followup = 엔진이 «이 실행은 어댑터의 턴 끝 훅이 낸 그 후속 글로 이어 붙인 실행» 임을 실행 식별자로 밝힌다
#   (예: Cursor식 클라우드 훅 — 다음 실행의 generation_id 가 "stop-hook-followup:<대화>:<글을 넣은 실행 id>:…").
#   입력 칸 기록을 주지 않는 엔진용이며, 어댑터는 «글을 넣은 그 실행 id» 와 정확히 이어질 때만 이 이름을 쓴다(2026-12-13 실측).
STRONG_EVIDENCE = ("transcript", "prompt_hook", "user_prompt", "engine_followup")
WEAK_EVIDENCE = ("stop_hook_active", "turn_without_user_prompt")


def evidence_problem(evidence, cfg=None):
    """증거 이름을 받아들일 수 없으면 그 사유("unknown_evidence"|"weak_disabled"), 받아들이면 None."""
    if evidence in STRONG_EVIDENCE:
        return None
    if evidence in WEAK_EVIDENCE:
        cfg = cfg if cfg is not None else load_config()
        return None if cfg.get("weak_confirm") is True else "weak_disabled"
    return "unknown_evidence"


def confirm_delivery_ex(sess, delivery_id, evidence, now=None, turn_id=None, cfg=None):
    """confirm_delivery 와 같고 (받아들였나, 거부 사유) 를 돌려준다.
    거부 사유: unknown_evidence · weak_disabled · locked · not_open(없는 시도·이미 확인됨·이미 끝난 글).
    turn_id = 엔진이 주는 턴 식별자(있으면 delivery 의 engine_turn 으로 적어 답 결속에 쓴다 · 6A P-3)."""
    now = time.time() if now is None else now
    why = evidence_problem(evidence, cfg)
    if why:
        sess.log("confirm_rejected", delivery=delivery_id, evidence=evidence, reason=why)
        return False, why
    with sess.locked() as held:
        if not held:
            return False, "locked"
        st = sess.state() or {}
        d = (st.get("deliveries") or {}).get(delivery_id)
        if not isinstance(d, dict) or d.get("confirmed_at"):
            return False, "not_open"
        mid = d["msg_id"]
        info = (st.get("stored") or {}).pop(mid, None)
        if info is None:
            return False, "not_open"        # 이미 끝난 글
        d["confirmed_at"] = now
        d["evidence"] = str(evidence)[:40]
        if turn_id is not None:
            d["engine_turn"] = str(turn_id)[:120]
        open_d = (st.get("deliveries") or {}).get(st.get("open_delivery") or "")
        if isinstance(open_d, dict) and open_d.get("msg_id") == mid:
            st["open_delivery"] = None
        _settle(st, mid, info.get("seq"), "delivered")
        _queue_ack(st, mid, "delivered", None, d.get("offer_id") or info.get("offer_id"))
        (st.get("attempts") or {}).pop(mid, None)
        st["last_in_ts"] = now
        write_json(sess.state_path, st)
        try:
            ensure_dir(sess.done_dir)
            os.replace(os.path.join(sess.inbox_dir, info.get("file", "")),
                       os.path.join(sess.done_dir, info.get("file", "")))
        except OSError:
            pass
        _prune(sess.done_dir, load_config().get("done_keep", 50))
    sess.log("confirm", id=mid, delivery=delivery_id, evidence=evidence)
    return True, None


def confirm_delivery(sess, delivery_id, evidence, now=None, turn_id=None):
    """엔진이 그 글을 실제로 받았다는 **증거**가 생겼다 → confirmed. 이때에만 ack delivered 가 대기열에 오른다.
    evidence 는 STRONG_EVIDENCE(항상)·WEAK_EVIDENCE(설정 weak_confirm 이 켜져 있을 때만) 중 하나여야 한다 — 모르는 이름은 거부."""
    return confirm_delivery_ex(sess, delivery_id, evidence, now, turn_id)[0]


def _close_origin(sess, st, cfg, why, now):
    """이번 턴을 연 delivery 기록(turn_origin)을 닫는다 — 사용자 턴 시작·세션 시작/종료·그 글의 실패/만료.
    결속을 기다리던 답(held_answer)은 결속되지 못했으므로 mirror on 이면 reply_to:null 로, off 면 버린다(6A P-3).
    반환: mirror on 일 때 outbox 에 써야 할 결정 하나 또는 None. st 를 고친다(쓰기는 호출부)."""
    held = st.pop("held_answer", None)
    origin = st.get("turn_origin")
    if origin and origin != "user":
        st["turn_origin"] = None
    if not isinstance(held, dict) or not isinstance(held.get("text"), str):
        return None
    mirror = st.get("mirror") if st.get("mirror") is not None else bool(cfg.get("mirror"))
    sess.log("held_" + ("unbound" if mirror else "dropped"), delivery=held.get("delivery_id"), reason=why)
    if not mirror:
        return None
    return {"reply_to": None, "room": None, "rid": None, "text": held["text"], "ts": held.get("ts") or now}


def requeue_stale(sess, cfg, now=None):
    """offered 가 offer_timeout_s 넘게 확인되지 않았고 세션이 턴을 돌리는 중도 아니면 pending 으로 되돌린다.
    offer_max 번 넣어 봤는데도 확인이 없으면 ack failed(unconfirmed) 로 끝낸다. 반환 'requeued'|'failed'|None."""
    now = time.time() if now is None else now
    with sess.locked() as held:
        if not held:
            return None
        st = sess.state() or {}
        did = st.get("open_delivery")
        d = (st.get("deliveries") or {}).get(did or "")
        if not isinstance(d, dict) or d.get("confirmed_at"):
            return None
        if now - float(d.get("offered_at") or 0) < float(cfg.get("offer_timeout_s", 600)):
            return None
        if turn_busy(st, cfg, now):
            return None
        mid = d["msg_id"]
        st["open_delivery"] = None
        if st.get("turn_origin") == did:        # 그 시도는 확인 없이 닫혔다 → 그 턴의 결속도 닫는다
            _queue_decided(st, _close_origin(sess, st, cfg, "requeued", now))
        result = "requeued"
        if int(d.get("attempt") or 1) >= int(cfg.get("offer_max", 3)):
            # 포기 → ack failed(unconfirmed). 로컬 글은 **아직 치우지 않는다**(v0.5 Q13): 본체 응답의 state 가
            # failed(상한)면 그때 치우고, pending(다시 줄 수 있음)이면 파일을 남겨 재제공을 기다린다(ack_flush).
            info = (st.get("stored") or {}).get(mid)
            if isinstance(info, dict):
                info["failed_wait"] = True
            _queue_ack(st, mid, "failed", "unconfirmed", (info or {}).get("offer_id"))
            (st.get("attempts") or {}).pop(mid, None)
            result = "failed"
        write_json(sess.state_path, st)
    sess.log("offer_" + result, id=mid, delivery=did)
    return result


_NOT_INPUT_TYPES = ("assistant", "tool_use", "tool_result", "function_call", "function_call_output", "reasoning",
                    # 훅 «출력» 기록(Claude Code 첨부) — 훅이 낸 글이지 엔진이 입력으로 받은 글이 아니다
                    "hook_success", "hook_blocking_error", "hook_non_blocking_error", "hook_cancelled",
                    "hook_system_message")
_NOT_INPUT_KEYS = ("toolUseResult", "tool_result", "output")
INPUT_WS = " \t\r\n"     # 정확 일치에서 무시하는 것: 입력 칸 **앞뒤**의 이 네 글자뿐(안쪽 글자는 그대로 비교)


def _input_strings(node, out):
    """세션 기록의 한 줄(JSON)에서 «엔진에 들어간 입력»일 수 있는 문자열만 모은다.
    모델의 답·도구 호출·도구 결과·훅 출력 기록은 건너뛴다(모델이 표지를 되받아 적은 것은 증거가 아니다)."""
    if isinstance(node, str):
        out.append(node)
    elif isinstance(node, list):
        for v in node:
            _input_strings(v, out)
    elif isinstance(node, dict):
        if node.get("type") in _NOT_INPUT_TYPES or node.get("role") == "assistant":
            return
        msg = node.get("message")
        if isinstance(msg, dict) and msg.get("role") == "assistant":
            return
        for k, v in node.items():
            if k not in _NOT_INPUT_KEYS:
                _input_strings(v, out)


def input_matches(field, injected_text, prefixes=("",)):
    """입력 칸 하나(field)가 넣은 글 전문과 **정확히 같은가**(6A P-1 «넣은 글과 정확히 같은 입력»).
    규칙: ① prefixes 중 하나가 field 맨 앞에 글자 그대로 있으면 그것을 떼어 낸다("" = 떼지 않음) — 접두어는 엔진이
    입력을 기록할 때 붙이는 고정 글자로, **어댑터가 명시**한다(예: Claude Code Stop block → "Stop hook feedback:\n")
    ② 양쪽 앞뒤의 공백·탭·줄바꿈(INPUT_WS)만 무시한다 ③ 나머지는 한 글자도 다르면 안 된다(품고 있음 ≠ 같음).
    prefixes 의 항목은 문자열(접두어만) 또는 (접두어, 접미어) 쌍 — 쌍이면 앞뒤 고정 글자를 둘 다 떼어 낸 나머지가 같아야 한다
    (엔진이 입력을 고정 틀로 감싸 기록하는 경우 · 예: Claude Code asyncRewake 깨움 기록 — 어댑터가 명시)."""
    if not isinstance(field, str) or not isinstance(injected_text, str):
        return False
    want = injected_text.strip(INPUT_WS)
    if not want:
        return False
    for p in prefixes or ("",):
        if isinstance(p, str):
            pre, suf = p, ""
        elif isinstance(p, (tuple, list)) and len(p) == 2 and all(isinstance(x, str) for x in p):
            pre, suf = p
        else:
            continue
        if not field.startswith(pre):
            continue
        rest = field[len(pre):].strip(INPUT_WS)
        if suf:
            if not rest.endswith(suf):
                continue
            rest = rest[:-len(suf)].strip(INPUT_WS)
        if rest == want:
            return True
    return False


def transcript_confirms(path, injected_text, tail_bytes=4 * 1024 * 1024, prefixes=("",)):
    """세션 기록(JSONL) 끝 tail_bytes 안에, **입력 칸 하나가 넣은 글 전문과 정확히 같은** 입력 쪽 기록이 있는가(6A P-1).
    «st:<delivery_id> 가 어딘가에 있다»·«넣은 글을 품은 더 긴 글»로는 확인하지 않는다(input_matches 규칙).
    모델의 답·도구 호출/결과·훅 출력 기록은 보지 않는다. prefixes = 엔진이 기록에 붙이는 접두어(어댑터가 정한다)."""
    if not isinstance(path, str) or not path or not isinstance(injected_text, str) or not injected_text.strip(INPUT_WS):
        return False
    try:
        size = os.path.getsize(path)
        with open(path, "rb") as f:
            if size > tail_bytes:
                f.seek(size - tail_bytes)
            data = f.read(tail_bytes)
    except OSError:
        return False
    marker = DELIVERY_RE.search(injected_text)
    needle = marker.group(0).encode("ascii") if marker else None
    for raw in data.split(b"\n"):
        if needle and needle not in raw:
            continue        # 빠른 거르기
        try:
            rec = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            continue
        found = []
        _input_strings(rec, found)
        if any(input_matches(f, injected_text, prefixes) for f in found):
            return True
    return False


def turn_companion(engine, key, delivery_id, transcript_path, max_s=3600.0, poll=1.0, sleep=time.sleep, prefixes=("",)):
    """넣은 글 하나의 턴을 따라다니는 짧은 보조 프로세스(대기 중 모델 비용 0). 하는 일:
      ① 세션 기록의 입력 쪽에 «넣은 글 전문»이 나타나면 confirmed 로 올리고 ack delivered 를 보낸다(다음 훅을 기다리지 않는다)
      ② 그 턴이 도는 동안 presence_every_s 마다 상태 알림(working)을 보낸다 — 대기 스크립트가 깨우고 끝난 뒤에도 «연결됨»
      ③ 확인을 기다리는 동안 holding 을 갱신한다
    턴이 끝났거나(turn_active 가 꺼짐) 다른 글의 턴으로 넘어갔거나 세션이 꺼지면 끝난다. 반환: 확인했나."""
    sess = Session(engine, key)
    end = time.time() + float(max_s)
    confirmed, last_beat = False, time.time()
    while True:
        st = sess.state()
        if not st or not st.get("tag") or not st.get("enabled") or st.get("ended"):
            return confirmed
        cfg = load_config()
        if not confirmed:
            text = next((d["text"] for d in open_deliveries(sess) if d["delivery_id"] == delivery_id), None)
            if text is None:
                confirmed = bool(((st.get("deliveries") or {}).get(delivery_id) or {}).get("confirmed_at"))
                if not confirmed:
                    return False        # 되돌려졌거나 포기한 시도
            elif transcript_confirms(transcript_path, text, prefixes=prefixes) and \
                    confirm_delivery(sess, delivery_id, "transcript"):
                confirmed = True
                ack_flush(sess, Api(cfg))
        st = sess.state() or {}
        if st.get("turn_origin") != delivery_id or not turn_busy(st, cfg):
            return confirmed            # 그 턴은 끝났다
        if time.time() >= end:
            return confirmed
        if time.time() - last_beat >= float(cfg.get("presence_every_s", 45.0)):
            last_beat = time.time()
            api = Api(cfg)
            notify_status(sess, api, "working")
            ack_flush(sess, api)        # holding 갱신 포함
        sleep(poll)


def spawn_detached(argv):
    """훅 프로세스가 끝난 뒤에도 도는 짧은 보조 프로세스를 띄운다(OS 중립). 실패해도 조용히."""
    import subprocess
    kw = {"stdin": subprocess.DEVNULL, "stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL,
          "close_fds": True}
    if os.name == "nt":
        kw["creationflags"] = getattr(subprocess, "DETACHED_PROCESS", 0x8) | getattr(
            subprocess, "CREATE_NEW_PROCESS_GROUP", 0x200)
    else:
        kw["start_new_session"] = True
    try:
        subprocess.Popen(list(argv), **kw)
        return True
    except (OSError, ValueError):
        return False


def text_delivery_ids(text):
    """글 안의 확인 표지 st:<delivery_id> 들(사용자 입력 훅 등에서 확인용)."""
    return DELIVERY_RE.findall(text) if isinstance(text, str) else []


def ack_flush(sess, api, timeout=None, now=None):
    """본체에 ack 를 보낸다(멱등). 세 가지가 나간다:
      · holding — 로컬에 저장했고 엔진 접수를 기다리는 글. 저장 직후 한 번, 그 뒤 본체가 알려 준 임대 만료
        (lease_until) 전에 다시. 결과(성공·거부·응답 없음)와 만료 시각을 state.json 의 hold 에 적는다.
        ★이 함수가 불릴 때만 연장된다 — 훅도 대기 스크립트도 살아 있지 않으면 연장되지 않고, 본체가 임대 끝에 재전달한다.
      · delivered — 엔진 수신이 **확인된** 글만(6A P-1). 임대 만료 뒤에 보내도 본체는 받는다.
      · failed — 형식이 틀렸거나 여러 번 넣어도 확인되지 않은 글
    delivered/failed 는 ack_pending 에 내구 기록돼 있고, 실패하면 남겨 다음 기회에 다시 보낸다."""
    now = time.time() if now is None else now
    st = sess.state() or {}
    if not st.get("tag"):
        return {"ok": True, "n": 0}
    cfg = api.cfg
    pend = [a for a in (st.get("ack_pending") or []) if isinstance(a, dict) and a.get("id")]
    final = {a["id"] for a in pend}
    hold = st.get("hold") if isinstance(st.get("hold"), dict) else {}
    stored0 = st.get("stored") if isinstance(st.get("stored"), dict) else {}
    holds = [mid for mid, v in stored0.items() if mid not in final and not (isinstance(v, dict) and v.get("failed_wait"))
             and _hold_due(hold.get(mid), now, cfg)]
    offer_of = {a["id"]: a["offer_id"] for a in pend if a.get("offer_id")}     # v0.5 offers 칸
    for mid in holds:
        if isinstance(stored0.get(mid), dict) and stored0[mid].get("offer_id"):
            offer_of[mid] = stored0[mid]["offer_id"]
    if not pend and not holds:
        return {"ok": True, "n": 0}
    if not ensure_bound(sess):
        return {"ok": False, "code": "needs_relink", "n": 0}
    groups = {}
    for a in pend:
        groups.setdefault((a.get("state") or "delivered", a.get("reason")), []).append(a["id"])
    if holds:
        groups[("holding", None)] = holds
    sent, fail, hold_new, drop, fail_final, stale = [], None, {}, [], [], []
    for (state, reason), ids in groups.items():
        for i in range(0, len(ids), 100):       # 본체 규칙: 한 번에 id 100개까지
            chunk = ids[i:i + 100]
            r = api.ack(st["tag"], chunk, state, reason, timeout=timeout,
                        offers={k: offer_of[k] for k in chunk if k in offer_of})
            if not r.get("ok"):
                fail = r
                if state == "holding":          # 응답을 확인하지 못했다 → 그 글의 새 주입을 보류한다
                    for mid in chunk:
                        hold_new[mid] = dict(hold.get(mid) or {}, ok=False, refused="no_response", at=now)
                break
            ignored = {x.get("id"): x.get("reason") for x in (r.get("ignored") or []) if isinstance(x, dict)}
            # v0.5 Q11: stale_offer = 그 ack 가 옛 회차의 것이었다 → 그 회차의 로컬 상태를 바꾸지 않고 기록만
            stale.extend(k for k, v in ignored.items() if v == "stale_offer")
            if state == "failed":
                # v0.5 Q13: 응답 항목의 state — failed(상한) → 로컬 정리 · pending → 로컬 글 유지(재제공 대기).
                # state 칸이 없는 본체(v0.4)는 failed 로 본다(그때까지의 동작 그대로). 본체에서 이미 끝난 글도 정리한다.
                got = {c.get("id"): c for c in (r.get("confirmed") or []) if isinstance(c, dict)}
                for k in chunk:
                    c = got.get(k)
                    if c is not None and c.get("state") == "pending":
                        continue
                    if c is None and ignored.get(k) == "stale_offer":
                        continue
                    fail_final.append(k)
            if state != "holding":
                sent.extend(chunk)              # already_confirmed·unknown·expired·stale_offer 도 다시 보낼 필요가 없다
                late = [c for c in (r.get("confirmed") or []) if isinstance(c, dict) and c.get("late")]
                if late:
                    sess.log("ack_late", n=len(late))       # 본체가 «전달 안 됨» 으로 넘긴 뒤 늦게 확인된 글
            else:
                okd = {}
                for c in (r.get("confirmed") or []):
                    if isinstance(c, dict) and c.get("id"):
                        okd[c["id"]] = (_num(c.get("lease_until")), _num(c.get("hold_until")))
                    elif isinstance(c, str):
                        okd[c] = (None, None)
                for mid in chunk:
                    if mid in okd:
                        # 승인 응답 {"id","state":"holding","lease_until","hold_until"}. 만료 시각은 본체가 준 값만 적는다.
                        # 칸이 없으면 «모름»(known False) — 추정하지 않는다. hold_until = 총 연장 한도(처음 나간 때+24시간).
                        hold_new[mid] = {"ok": True, "at": now, "lease_until": okd[mid][0], "hold_until": okd[mid][1],
                                         "known": okd[mid][0] is not None, "src": "holding"}
                    elif ignored.get(mid) == "stale_offer":
                        continue                # 기록만(로컬 임대 기록을 바꾸지 않는다)
                    else:
                        why = str(ignored.get(mid) or "not_confirmed")[:40]
                        hold_new[mid] = dict(hold.get(mid) or {}, ok=False, refused=why, at=now)
                        if why in ("unknown", "expired") or why.startswith("already_"):
                            drop.append(mid)    # 본체에서 이미 끝난 글(정리됨·전달 안 됨 처리 등) — 더 붙들지 않는다
            if ignored:
                sess.log("ack_ignored", n=len(ignored), state=state,
                         reasons=",".join(sorted({str(v) for v in ignored.values()})))
        if fail is not None:
            break
    if stale:
        sess.log("ack_stale_offer", n=len(stale))
    if sent or hold_new:
        def work(s):
            s["ack_pending"] = [a for a in (s.get("ack_pending") or []) if a.get("id") not in sent]
            stored = s.get("stored") if isinstance(s.get("stored"), dict) else {}
            h0 = s.get("hold") if isinstance(s.get("hold"), dict) else {}
            for mid in [k for k in sent if isinstance(stored.get(k), dict) and stored[k].get("failed_wait")]:
                h0.pop(mid, None)       # failed 를 보냈다 → 본체가 임대를 풀었다(수용량을 막지 않게)
            for mid in fail_final:
                info = stored.pop(mid, None)
                if info is not None:
                    _settle(s, mid, info.get("seq"), "failed")
                    _move(os.path.join(sess.inbox_dir, info.get("file", "")), sess.done_dir)
                    (s.get("attempts") or {}).pop(mid, None)
            for mid in drop:
                info = stored.pop(mid, None)
                if info is not None:
                    _settle(s, mid, info.get("seq"), "failed")
                    _move(os.path.join(sess.inbox_dir, info.get("file", "")), sess.done_dir)
                    if (s.get("deliveries") or {}).get(s.get("open_delivery") or "", {}).get("msg_id") == mid:
                        s["open_delivery"] = None
                    if (s.get("deliveries") or {}).get(s.get("turn_origin") or "", {}).get("msg_id") == mid:
                        _queue_decided(s, _close_origin(sess, s, cfg, "expired", now))
            h = s.get("hold") if isinstance(s.get("hold"), dict) else {}
            h.update(hold_new)
            s["hold"] = {k: v for k, v in h.items() if k in stored}
        sess.update(work)
        n_ok = sum(1 for v in hold_new.values() if v.get("ok"))
        sess.log("ack", n=len(sent), holding=n_ok, refused=len(hold_new) - n_ok)
    if fail is not None:
        sess.log("ack_fail", code=fail.get("code"), n=len(pend) - len(sent))
        return {"ok": False, "code": fail.get("code"), "n": len(sent), "resp": fail}
    return {"ok": True, "n": len(sent), "holding": sum(1 for v in hold_new.values() if v.get("ok")),
            "refused": sum(1 for v in hold_new.values() if not v.get("ok"))}


# ───────────────────────── 보내기: 결속·조각 동결·멱등 (6A P-3) ─────────────────────────
def split_text(text, max_bytes, parts_max):
    """UTF-8 글자를 쪼개지 않고 max_bytes 이하 조각으로 나눈다. parts_max 를 넘는 분량은 버린다. (조각들, 잘렸나)."""
    max_bytes = max(4, int(max_bytes))
    parts_max = max(1, int(parts_max))
    b = text.encode("utf-8")
    parts, i = [], 0
    while i < len(b) and len(parts) < parts_max:
        j = min(i + max_bytes, len(b))
        while j < len(b) and j > i and (b[j] & 0xC0) == 0x80:
            j -= 1
        if j == i:
            j = min(i + max_bytes, len(b))
        parts.append(b[i:j].decode("utf-8", "ignore"))
        i = j
    return (parts or [""]), i < len(b)


def outbox_write(sess, cfg, text, reply_to=None, room=None, response_id=None, now=None):
    """답을 outbox/ 파일로 쓴다. **조각을 이 시점에 동결**한다(parts[] · ts) — 재시도는 이 파일 그대로.
    idem = <세션 키>:<논리 응답 id> (네이티브 turn id 에 기대지 않는다)."""
    now = time.time() if now is None else now
    sess.make_dirs()
    lim = limits_of(cfg)
    parts, truncated = split_text(text, lim["text_max_bytes"], lim["parts_max"])
    rid = _safe_name(response_id or ("r" + uuid.uuid4().hex[:16]), 40)
    st = sess.state() or {}
    rec = {"turn_id": rid, "reply_to": reply_to, "room": room, "text": text, "ts": now, "truncated": truncated,
           "idem": "%s:%s" % (sess.key, rid), "parts": parts, "parts_done": 0, "binding": st.get("binding")}
    path = os.path.join(sess.outbox_dir, "%013d-%s.json" % (int(now * 1000), rid))
    write_json(path, rec)
    sess.log("outbox_write", turn=rid, bytes=len(text.encode("utf-8")), parts=len(parts),
             truncated=truncated, reply=bool(reply_to))
    return path


def outbox_pending(sess):
    return _list_json(sess.outbox_dir)


def _queue_decided(st, decision):
    """올리기로 정한 답 하나를 state 의 answer_retry 에 적는다(outbox 파일로 옮겨질 때까지의 내구 기록)."""
    if decision:
        q = st.get("answer_retry") if isinstance(st.get("answer_retry"), list) else []
        q.append(decision)
        st["answer_retry"] = q


def _flush_decided(sess, st, cfg, now):
    """answer_retry 의 답을 outbox 파일로 옮긴다. 파일 쓰기가 성공한 것만 목록에서 뺀다(실패분은 다음 훅에서 다시 · 6A P-2
    «저장 뒤 전진»). 반환 (쓴 경로들, 실패 수). st 를 고친다(쓰기는 호출부)."""
    q = st.get("answer_retry") if isinstance(st.get("answer_retry"), list) else []
    paths, left = [], []
    for dec in q:
        if not isinstance(dec, dict) or not isinstance(dec.get("text"), str):
            continue
        try:
            paths.append(outbox_write(sess, cfg, dec["text"], reply_to=dec.get("reply_to"), room=dec.get("room"),
                                      response_id=dec.get("rid"), now=dec.get("ts") or now))
        except OSError:
            left.append(dec)
    if left:
        st["answer_retry"] = left
        sess.log("outbox_write_fail", n=len(left))
    else:
        st.pop("answer_retry", None)
    return paths, len(left)


def _spool_dir(sess):
    return os.path.join(sess.dir, "turnend")


def _spool_turn(sess, last_text, turn_id, now):
    """잠금을 못 잡은 턴 종료 — 상태는 건드리지 않고 그 턴의 답만 고유 이름 파일로 남긴다(잠금 불필요 · 원자적 쓰기).
    다음에 잠금을 잡은 호출(finish_turn·user_prompt·session_started)이 순서대로 처리한다."""
    try:
        path = os.path.join(_spool_dir(sess), "%013d-%s.json" % (int(now * 1000), uuid.uuid4().hex[:8]))
        write_json(path, {"text": last_text if isinstance(last_text, str) else None, "turn_id": turn_id, "ts": now})
        return True
    except OSError:
        return False


def _decide(sess, st, cfg, last_text, now, turn_id=None):
    """턴 하나의 끝을 state 에 반영한다(잠금 안에서 · 쓰기는 호출부). 반환: 답 처리 종류
    bound(그 delivery 의 답으로 결정) · held(결속 대기) · mirror(reply_to:null) · none(올리지 않음).
    ◇ origin(이번 턴을 연 delivery)은 그 delivery 가 **확인되어 답이 결속될 때까지** 유지한다. 닫히는 때는
      확인+결속 · 사용자 턴 시작(user_prompt) · 세션 시작/종료 · 그 글의 실패/만료(_close_origin) 뿐이다.
    ◇ 확인 전에 끝난 턴의 답은 올리지 않고 held_answer 로 붙들어 둔다(6A P-3 «결속이 확인될 때만 reply_to»).
      나중에 확인되면 그때의 답(비었으면 붙든 답)을 reply_to 로 올린다. 결속 없이 닫히면 mirror 규칙(_close_origin).
    ◇ turn_id(엔진 턴 식별자)가 주어지고 delivery 에 engine_turn 이 적혀 있는데 다르면 결속하지 않는다(origin 유지)."""
    origin = st.get("turn_origin")
    d = (st.get("deliveries") or {}).get(origin) if origin and origin != "user" else None
    has_text = isinstance(last_text, str) and bool(last_text.strip())
    mirror = st.get("mirror") if st.get("mirror") is not None else bool(cfg.get("mirror"))
    if isinstance(d, dict) and not d.get("answered"):
        same_turn = not (turn_id is not None and d.get("engine_turn") is not None
                         and str(turn_id) != str(d.get("engine_turn")))
        if d.get("confirmed_at") and same_turn:
            held = st.pop("held_answer", None)
            text = last_text if has_text else (held.get("text") if isinstance(held, dict) else None)
            st["turn_origin"] = None
            if isinstance(text, str) and text.strip():
                d["answered"] = True
                _queue_decided(st, {"reply_to": d["msg_id"], "room": d.get("room"), "rid": d["delivery_id"],
                                    "text": text, "ts": now})
                return "bound"
            return "none"
        if d.get("confirmed_at"):
            return "none"           # 확인은 됐지만 다른 엔진 턴의 끝 — 그 턴의 끝을 기다린다
        if has_text:
            st["held_answer"] = {"delivery_id": d["delivery_id"], "text": last_text, "ts": now}
        return "held"
    if isinstance(d, dict):
        st["turn_origin"] = None    # 이미 답을 올린 delivery 의 턴 — 중복 종료 훅
        return "none"
    st["turn_origin"] = None        # 사용자 턴(또는 기록이 지워진 delivery)의 끝 — 다음 종료 훅은 «턴 시작 미관측»
    if has_text and mirror and origin:
        _queue_decided(st, {"reply_to": None, "room": None, "rid": None, "text": last_text, "ts": now})
        return "mirror"
    return "none"


def _drain_spool(sess, st, cfg, now):
    """잠금 밖에서 남겨 둔 턴 종료(_spool_turn)를 순서대로 반영한다(잠금 안에서). 반환: 처리한 파일들."""
    done = []
    for path in _list_json(_spool_dir(sess)):
        rec = read_json(path, None)
        if isinstance(rec, dict):
            _decide(sess, st, cfg, rec.get("text"), float(rec.get("ts") or now), rec.get("turn_id"))
        done.append(path)
    return done


def finish_turn(sess, cfg, last_text, now=None, turn_id=None, current=True):
    """턴이 끝났다 — 이 턴의 답을 올릴지 정하고(_decide 규칙 · 6A P-3), 정한 답을 outbox 파일로 쓴다.
    순서: 잠금 → 남겨 둔 턴 종료 반영 → 이번 턴 반영 → 정한 답을 파일로(성공분만 목록에서 뺌) → state 저장.
    current=False 면 이번 턴 없이 남은 일만 처리한다.
    반환 {"ok", "answer": bound|held|mirror|none|locked|write_failed, "paths": [쓴 outbox 파일]}.
    ★잠금을 못 잡으면 상태를 바꾸지 않고 그 턴의 답만 대기 파일로 남긴 뒤 ok:false·answer:locked 를 돌려준다."""
    now = time.time() if now is None else now
    with sess.locked() as held:
        if not held:
            spooled = _spool_turn(sess, last_text, turn_id, now) if current else False
            sess.log("lock_fail", op="finish_turn", spooled=spooled)
            return {"ok": False, "answer": "locked", "paths": [], "spooled": spooled}
        st = sess.state() or {}
        spooled = _drain_spool(sess, st, cfg, now)
        kind = _decide(sess, st, cfg, last_text, now, turn_id) if current else "none"
        paths, failed = _flush_decided(sess, st, cfg, now)
        write_json(sess.state_path, st)
        for p in spooled:
            try:
                os.unlink(p)
            except OSError:
                pass
    if failed and kind in ("bound", "mirror"):
        kind = "write_failed"
    return {"ok": not failed, "answer": kind, "paths": paths}


_PERMANENT = (400, 409, 413, 422)


def outbox_flush(sess, api, cfg, deadline=None):
    """outbox/ 의 답을 오래된 것부터 올린다. 조각마다 진행을 내구 기록하고, 실패하면 파일을 남긴다(같은 idem+part 로 다시).
    결속(6A P-4)이 지금 auth 와 다른 파일은 올리지 않고 그대로 둔다. 반환 {ok, sent, left, held, code}."""
    st = sess.state() or {}
    tag = st.get("tag")
    out = {"ok": True, "sent": 0, "left": 0, "held": 0, "code": None}
    if not tag:
        out.update(ok=False, code="not_registered")
        return out
    cur = current_binding()
    lk = FileLock(os.path.join(sess.dir, "outbox.lock"), stale_s=60.0)
    if not lk.acquire(0):
        out["left"] = len(outbox_pending(sess))
        return out      # 다른 프로세스가 올리는 중
    try:
        files = outbox_pending(sess)
        for idx, path in enumerate(files):
            lk.heartbeat()
            rec = read_json(path, None)
            if not isinstance(rec, dict) or not isinstance(rec.get("parts"), list) or not rec["parts"]:
                _move(path, sess.dead_dir)
                continue
            if not cur or rec.get("binding") != cur or st.get("binding") != cur:
                out["held"] += 1        # 다른 계정·주소로 새지 않게 보관
                continue
            parts = rec["parts"]
            fail, redacted = None, bool(rec.get("redacted"))
            for i in range(int(rec.get("parts_done") or 0), len(parts)):
                remain = None
                if deadline is not None:
                    remain = deadline - time.time()
                    if remain <= 0.05:
                        fail = {"ok": False, "code": "budget", "status": 0}
                        break
                body = {"idem": rec.get("idem"), "reply_to": rec.get("reply_to"), "text": parts[i],
                        "turn_id": rec.get("turn_id"), "part": i + 1, "parts": len(parts),
                        "truncated": bool(rec.get("truncated")) and i == len(parts) - 1, "ts": rec.get("ts")}
                # 5절 «방»: reply_to 가 있으면 본체가 그 글의 방에 올린다 → room 을 보내지 않는다.
                if not rec.get("reply_to") and rec.get("room"):
                    body["room"] = rec["room"]
                r = api.outbox(tag, body, timeout=min(api.timeout, remain) if remain else None)
                if not r.get("ok"):
                    fail = r
                    break
                redacted = redacted or bool(r.get("redacted"))
                rec["parts_done"] = i + 1
                if redacted:
                    rec["redacted"] = True      # 본체가 비밀값 부분을 가렸다 — 기록만 한다
                write_json(path, rec)
            if fail is None:
                rec["sent_ts"] = time.time()
                write_json(path, rec)
                _move(path, sess.sent_dir)
                _prune(sess.sent_dir, cfg.get("done_keep", 50))
                sess.update(last_out_ts=time.time())
                sess.log("outbox_sent", turn=rec.get("turn_id"), parts=len(parts),
                         truncated=bool(rec.get("truncated")), redacted=redacted)
                out["sent"] += 1
                continue
            if fail.get("code") == "token_revoked":
                sess.update(needs_relink=True)
            if int(fail.get("status") or 0) in _PERMANENT:
                # 다시 보내도 같은 거절 → 줄을 막지 않게 dead/ 로 치운다(규격에 없는 폴더 — 수정 제안).
                rec["dead_code"] = scrub(str(fail.get("code")))
                write_json(path, rec)
                _move(path, sess.dead_dir)
                sess.log("outbox_dead", turn=rec.get("turn_id"), code=fail.get("code"))
                continue
            sess.log("outbox_fail", turn=rec.get("turn_id"), code=fail.get("code"), status=fail.get("status"))
            out.update(ok=False, code=fail.get("code"), left=len(files) - idx - out["held"], resp=fail)
            return out
        return out
    finally:
        lk.release()


def _move(path, folder):
    try:
        ensure_dir(folder)
        os.replace(path, os.path.join(folder, os.path.basename(path)))
    except OSError:
        pass


# ───────────────────────── 사용자 명령 (규격 4절) ─────────────────────────
def _label(cwd, key):
    base = os.path.basename(os.path.normpath(cwd)) if cwd else ""
    return ("%s·%s" % (base, key[:8])) if base else key[:8]


def _init_session(sess, resp, cwd, now):
    s = resp.get("session") if isinstance(resp.get("session"), dict) else {}
    tag = s.get("tag")
    if not isinstance(tag, str) or not tag:
        return None
    sess.make_dirs()
    bind = current_binding()

    def work(st):
        if st.get("tag") != tag or st.get("binding") != bind:
            # 다른 자리·다른 계정이 됐다 → 커서·중복 표지는 그 자리의 것이므로 새로 시작한다.
            for k in ("cursor", "confirmed_through", "settled", "stored", "deliveries", "open_delivery",
                      "attempts", "ack_pending", "turn_origin", "held_answer"):
                st.pop(k, None)
            for p in _list_json(sess.inbox_dir):
                _move(p, sess.done_dir)
        st.update({"tag": tag, "engine": sess.engine, "session_key": sess.key,
                   "label": s.get("label") or _label(cwd, sess.key), "enabled": True, "ended": False,
                   "binding": bind, "needs_relink": False})
        if isinstance(s.get("room"), dict):
            st["room"] = s["room"]
        st.setdefault("registered_at", now)
        st.setdefault("cursor", None)
    out = sess.update(work)
    return "locked" if out is None else out


def connect(engine, key, code=None, cwd=None, now=None, capabilities=None):
    """`/sessiontalk <코드>`(claim) 또는 토큰이 이미 있을 때의 `/sessiontalk`(POST /sessions). 반환 {ok, line, code}."""
    now = time.time() if now is None else now
    try:
        sess = Session(engine, key)
    except ValueError:
        return {"ok": False, "code": "bad_session", "line": "세션톡 연결 실패: " + ERR_TEXT["bad_session"]}
    ensure_config()
    cfg = load_config()
    api = Api(cfg)
    cwd_name = os.path.basename(os.path.normpath(cwd)) if cwd else ""
    host, label = socket.gethostname(), _label(cwd, key)
    if code is not None:
        if not isinstance(code, str) or not CODE_RE.match(code):
            return {"ok": False, "code": "schema", "line": "세션톡 연결 실패: " + ERR_TEXT["schema"]}
        if not api.cfg_base:
            return {"ok": False, "code": "no_base_url", "line": "세션톡 연결 실패: " + ERR_TEXT["no_base_url"]}
        # 동시 전송 금지: 한 번에 한 claim 만(응답을 받거나 시간 초과가 난 뒤에만 다음 번호).
        gate = FileLock(os.path.join(home(), "claim.lock"), stale_s=api.timeout + 30.0)
        if not gate.acquire(timeout=api.timeout + 5.0):
            return {"ok": False, "code": "busy", "line": "세션톡 연결 실패: 다른 연결 시도가 진행 중입니다 — 잠시 뒤 다시"}
        try:
            cid, seq = _claim_ticket(code, now)
            if seq > 100:
                return {"ok": False, "code": "code_used",
                        "line": "세션톡 연결 실패: 이 코드로는 더 시도할 수 없습니다 — 새 코드를 받으세요"}
            r = api.claim(code, engine, key, label, host, cwd_name, claim_id=cid, claim_seq=seq,
                          capabilities=capabilities)
            # 응답 대조(v0.4): 이 성공 응답이 «지금 기록된 claim_id · 가장 큰 claim_seq» 의 것일 때만 토큰을 저장한다.
            # 오래된 번호의 응답은 버린다 — 인증 파일을 덮어쓰지 않는다.
            current = _claim_current(code)
            # ★응답 대조 → 토큰 저장 → 설정 저장까지 **claim 잠금 안에서**(Codex 리뷰 8). 잠금을 먼저 풀면 그 사이
            # 더 새 번호의 claim 이 토큰을 저장한 뒤 이 (낡은) 응답이 auth.json 을 덮을 수 있다.
            if r.get("ok") and current != (cid, seq):
                return {"ok": False, "code": "claim_superseded",
                        "line": "세션톡 연결 실패: 더 새 연결 시도가 있었습니다 — 그 결과를 따릅니다"}
            stale = r.get("code") == "claim_stale" and auth_info()["present"]
            if not stale and r.get("ok"):
                tok = r.get("token")
                if not isinstance(tok, str) or not tok:
                    r = _err("bad_response", ERR_TEXT["bad_response"])
                else:
                    try:
                        auth_save(tok, r.get("account"), api.cfg_base, now)
                    except OSError:
                        # 교환은 됐는데 토큰을 못 적었다 → 6A P-4 복구 경로(같은 코드로 다시)
                        return {"ok": False, "code": "auth_write",
                                "line": "세션톡 연결 실패: 토큰을 저장하지 못했습니다 — " + RETRY_SAME_CODE}
                    keep = {k: r[k] for k in ("limits", "poll") if isinstance(r.get(k), dict)}
                    if keep:
                        save_config(**keep)
            if not r.get("ok") and r.get("code") == "token_revoked":
                auth_clear()
        finally:
            gate.release()
        if stale:
            # 더 새 번호가 이미 처리됐다 — 저장된 토큰을 그대로 두고 그 토큰으로 등록을 마친다.
            r = api.register(engine, key, label, host, cwd_name, capabilities)
            if not r.get("ok") and r.get("code") == "token_revoked":
                auth_clear()
    else:
        if not auth_info()["present"]:
            return {"ok": False, "code": "no_token", "line": "세션톡: 연결되지 않음 — /sessiontalk <연결 코드>"}
        r = api.register(engine, key, label, host, cwd_name, capabilities)
        if not r.get("ok") and r.get("code") == "token_revoked":
            auth_clear()        # 5-1: 401 token_revoked → auth.json 을 지우고 안내
    if not r.get("ok"):
        line = "세션톡 연결 실패: " + explain(r, cfg)
        if code is not None and is_net_error(r):
            line += " — " + RETRY_SAME_CODE     # 본체가 처리했는지 알 수 없다(응답 유실·시간 초과)
        return {"ok": False, "code": r.get("code"), "line": line}
    st = _init_session(sess, r, cwd, now)
    if st == "locked":
        return {"ok": False, "code": "locked", "line": "세션톡 연결 실패: 세션 파일이 잠겨 있습니다 — 잠시 뒤 /sessiontalk"}
    if st is None:
        return {"ok": False, "code": "bad_response", "line": "세션톡 연결 실패: " + ERR_TEXT["bad_response"]}
    sess.log("registered", tag=st["tag"], via="claim" if code is not None else "token")
    return {"ok": True, "code": "ok",
            "line": "세션톡 연결됨(계정 %s · 세션 %s)" % (auth_info().get("account", "?"), _clean(st.get("label")))}


def _ago(ts, now):
    if not isinstance(ts, (int, float)) or ts <= 0:
        return "없음"
    d = max(0, int(now - ts))
    if d < 60:
        return "%d초 전" % d
    if d < 3600:
        return "%d분 전" % (d // 60)
    return "%d시간 전" % (d // 3600)


def status(engine, key, now=None):
    """로컬 파일만 읽는다(망 호출 없음)."""
    now = time.time() if now is None else now
    try:
        sess = Session(engine, key)
    except ValueError:
        return {"ok": False, "code": "bad_session", "line": "세션톡: " + ERR_TEXT["bad_session"]}
    a = auth_info()
    st = sess.state()
    if not st or not st.get("tag"):
        if a["present"]:
            return {"ok": True, "registered": False,
                    "line": "세션톡: 이 컴퓨터는 연결됨(계정 %s) · 이 세션은 등록되지 않음 — /sessiontalk 로 등록" % a["account"]}
        return {"ok": True, "registered": False, "line": "세션톡: 연결되지 않음 — /sessiontalk <연결 코드>"}
    n_in, n_out = inbox_count(sess), len(outbox_pending(sess))
    if not a["present"]:
        head = "토큰 없음"
    elif st.get("needs_relink") or not binding_ok(sess, st):
        head = "다시 등록 필요(/sessiontalk)"
    else:
        head = "연결됨"
    waiting = 1 if open_deliveries(sess) else 0
    line = ("세션톡: %s · 계정 %s · 세션 %s · 중계 %s · 받은 글 대기 %d · 확인 대기 %d · 보낼 글 대기 %d"
            " · 마지막 받음 %s · 마지막 보냄 %s") % (
        head, a.get("account", "?"), _clean(st.get("label")), "켜짐" if st.get("enabled") else "꺼짐",
        n_in, waiting, n_out, _ago(st.get("last_in_ts"), now), _ago(st.get("last_out_ts"), now))
    return {"ok": True, "registered": True, "enabled": bool(st.get("enabled")), "inbox": n_in, "outbox": n_out,
            "line": line}


def notify_status(sess, api, state, timeout=2.0, **extra):
    """본체 화면의 «쉬는 중/일하는 중» 표시(5-6). 실패해도 조용히."""
    st = sess.state() or {}
    if not st.get("tag") or not binding_ok(sess, st):
        return {"ok": False, "code": "needs_relink"}
    return api.status(st["tag"], state, timeout=timeout, **extra)


LOCKED_LINE = "세션톡: 세션 파일이 다른 작업에 잠겨 있어 바꾸지 못했습니다 — 잠시 뒤 다시"


def set_enabled(engine, key, flag):
    try:
        sess = Session(engine, key)
    except ValueError:
        return {"ok": False, "code": "bad_session", "line": "세션톡: " + ERR_TEXT["bad_session"]}
    st = sess.state()
    if not st or not st.get("tag"):
        return {"ok": False, "code": "not_registered", "line": "세션톡: " + ERR_TEXT["not_registered"]}
    if sess.update(enabled=bool(flag), ended=False) is None:
        return {"ok": False, "code": "locked", "line": LOCKED_LINE}
    sess.log("on" if flag else "off")
    notify_status(sess, Api(load_config()), "idle" if flag else "off")
    return {"ok": True, "line": "세션톡: 중계를 %s(등록은 유지)" % ("켰습니다" if flag else "껐습니다")}


def set_mirror(engine, key, flag):
    try:
        sess = Session(engine, key)
    except ValueError:
        return {"ok": False, "code": "bad_session", "line": "세션톡: " + ERR_TEXT["bad_session"]}
    if not (sess.state() or {}).get("tag"):
        return {"ok": False, "code": "not_registered", "line": "세션톡: " + ERR_TEXT["not_registered"]}
    if sess.update(mirror=bool(flag)) is None:
        return {"ok": False, "code": "locked", "line": LOCKED_LINE}
    return {"ok": True, "line": "세션톡: 모든 답 올리기(mirror)를 %s" % ("켰습니다" if flag else "껐습니다")}


def leave(engine, key):
    try:
        sess = Session(engine, key)
    except ValueError:
        return {"ok": False, "code": "bad_session", "line": "세션톡: " + ERR_TEXT["bad_session"]}
    st = sess.state()
    if not st or not st.get("tag"):
        return {"ok": False, "code": "not_registered", "line": "세션톡: " + ERR_TEXT["not_registered"]}
    cfg = load_config()
    if not binding_ok(sess, st):
        # 다른 계정·주소의 등록이다 — 지금 토큰으로는 지울 수 없다. 로컬만 정리한다.
        shutil.rmtree(sess.dir, ignore_errors=True)
        return {"ok": True, "line": "세션톡: 이 세션의 로컬 등록을 지웠습니다(본체 쪽 등록은 세션톡 화면에서 해제하세요)"}
    r = Api(cfg).delete(st["tag"])
    if r.get("ok") or int(r.get("status") or 0) == 404:
        shutil.rmtree(sess.dir, ignore_errors=True)
        return {"ok": True, "line": "세션톡: 이 세션의 등록을 해제했습니다"}
    off = sess.update(enabled=False) is not None
    sess.log("leave_fail", code=r.get("code"), off=off)
    return {"ok": False, "code": r.get("code"),
            "line": "세션톡 등록 해제 실패: %s — %s 잠시 뒤 다시 /sessiontalk leave" % (
                explain(r, cfg), "중계는 껐습니다." if off else "중계도 끄지 못했습니다(세션 파일 잠김).")}


def run_command(engine, key, args, cwd=None, capabilities=None):
    """규격 4절의 인자 한 줄을 해석해 실행한다. **모델을 거치지 않는** 진입점(엔진 훅·CLI 공용).
    인자는 셸을 거치지 않은 문자열이어야 한다(어댑터 책임). 반환 {ok, line, code}."""
    words = (args or "").split()
    low = words[0].lower() if words else ""
    if len(words) == 2 and low == "mirror" and words[1].lower() in ("on", "off"):
        return set_mirror(engine, key, words[1].lower() == "on")
    if len(words) > 1:
        return {"ok": False, "code": "usage", "line": USAGE}
    if low == "status":
        return status(engine, key)
    if low in ("on", "off"):
        return set_enabled(engine, key, low == "on")
    if low == "leave":
        return leave(engine, key)
    if not words:
        try:
            st = Session(engine, key).state() or {}
        except ValueError:
            st = {}
        relink = bool(st.get("tag")) and auth_info()["present"] and (st.get("needs_relink") or
                                                                     st.get("binding") != current_binding())
        if (st.get("tag") and not relink) or not auth_info()["present"]:
            return status(engine, key)
        return connect(engine, key, None, cwd, capabilities=capabilities)
    return connect(engine, key, words[0], cwd, capabilities=capabilities)


# ───────────────────────── 엔진 어댑터가 부르는 묶음 동작 ─────────────────────────
def _turn_boundary(sess, st, cfg, now, why, drained):
    """턴의 경계(사용자 턴 시작·세션 시작/종료)에서: 남겨 둔 턴 종료를 먼저 반영하고, 열린 origin 을 닫고,
    정한 답을 파일로 옮긴다. update(fn) 의 fn 안에서 부른다(잠금 안). drained 에 처리한 대기 파일을 모은다."""
    drained.extend(_drain_spool(sess, st, cfg, now))
    _queue_decided(st, _close_origin(sess, st, cfg, why, now))
    _flush_decided(sess, st, cfg, now)


def _unlink_all(paths):
    for p in paths:
        try:
            os.unlink(p)
        except OSError:
            pass


def session_started(engine, key, transcript_path=None, now=None):
    """세션 시작·재개 훅. 로컬 표시만 고친다(망 호출 없음). 반환: 이 세션이 중계 중인가(잠금 실패면 False)."""
    now = time.time() if now is None else now
    sess = Session(engine, key)
    if not sess.active():
        return False
    cfg, drained = load_config(), []

    def work(st):
        _turn_boundary(sess, st, cfg, now, "session_start", drained)
        st["ended"] = False
        st["turn_active"] = False
        st["turn_origin"] = None        # 새로 열린 창의 첫 턴은 어떤 delivery 의 턴도 아니다
        st["block_streak"] = 0
        if transcript_path:
            st["transcript_path"] = transcript_path
    if sess.update(work) is None:
        return False
    _unlink_all(drained)
    return True


def session_ended(engine, key, now=None):
    """세션 종료 훅. 대기 스크립트가 다음 바퀴에서 스스로 끝나게 표시하고, 열린 origin 을 닫는다. 잠금 실패면 False."""
    now = time.time() if now is None else now
    sess = Session(engine, key)
    if not sess.active():
        return False
    cfg, drained = load_config(), []

    def work(st):
        _turn_boundary(sess, st, cfg, now, "session_end", drained)
        st.update(ended=True, turn_active=False, turn_origin=None)
    if sess.update(work) is None:
        return False
    _unlink_all(drained)
    return True


def user_prompt(engine, key, prompt=None, now=None, turn_id=None, prefixes=("",)):
    """사용자 입력 훅. 입력 글(앞뒤 공백 제외)이 지금 offered 인 글 전문과 **정확히 같으면**(input_matches) 그것은
    우리가 넣은 글이다 → 확인하고 그 delivery 를 이번 턴의 origin 으로 둔다. 아니면 «사용자가 직접 시작한 턴»
    (연속 계수 초기화 · 열린 origin 은 닫힌다 · 이 턴의 답은 세션톡 글의 답이 아니다).
    turn_id = 엔진 턴 식별자(있으면 확인 기록에 남겨 답 결속에 쓴다). prefixes = 엔진이 입력에 붙이는 접두어.
    반환 {"active", "ok", "confirmed": [delivery_id…]} — ok:false = 세션 파일 잠금 실패(아무것도 바꾸지 않음)."""
    now = time.time() if now is None else now
    sess = Session(engine, key)
    if not sess.active():
        return {"active": False, "ok": True, "confirmed": []}
    cfg, drained = load_config(), []
    confirmed = []
    if isinstance(prompt, str) and "st:" in prompt:
        for d in open_deliveries(sess):
            # 표지만으로도, 넣은 글을 품은 더 긴 입력으로도 확인하지 않는다 — 입력 전체가 넣은 글과 같아야 한다.
            if input_matches(prompt, d["text"], prefixes) and \
                    confirm_delivery(sess, d["delivery_id"], "prompt_hook", now, turn_id):
                confirmed.append(d["delivery_id"])

    def work(st):
        if confirmed:
            if st.get("turn_origin") != confirmed[-1]:
                _turn_boundary(sess, st, cfg, now, "other_delivery", drained)
            st.update(turn_origin=confirmed[-1], turn_active=True, turn_ts=now)
            return
        _turn_boundary(sess, st, cfg, now, "user_prompt", drained)
        st.update(turn_origin="user", turn_active=True, turn_ts=now, consecutive=0, block_streak=0,
                  cap_notified=False)
    if sess.update(work) is None:
        return {"active": True, "ok": False, "confirmed": confirmed}
    _unlink_all(drained)
    return {"active": True, "ok": True, "confirmed": confirmed}


def sync(sess, cfg, api=None, deadline=None, fetch=True, now=None):
    """보낼 글 올리기 → ack 재시도 → (선택) 받을 글 엿보기(wait=0). 본체 장애가 나면 그 뒤 호출을 건너뛰고
    net_backoff_s 동안 망을 쉬게 표시한다. 반환 {ok, sent, new, skipped}."""
    now = time.time() if now is None else now
    api = api or Api(cfg)
    res = {"ok": True, "sent": 0, "new": 0, "skipped": None}
    st = sess.state() or {}
    if now < float(st.get("net_fail_until") or 0):
        res.update(ok=False, skipped="backoff")
        return res
    if not ensure_bound(sess):
        res.update(ok=False, skipped="needs_relink")
        return res
    out = outbox_flush(sess, api, cfg, deadline)
    res["sent"] = out["sent"]
    bad = out.get("resp") if not out["ok"] else None
    if bad is None:
        a = ack_flush(sess, api, timeout=_remain(deadline, api.timeout), now=now)
        bad = a.get("resp") if not a["ok"] else None
    if bad is None and fetch and _remain(deadline, api.timeout) > 0.1:
        f = inbox_fetch(sess, api, 0.0, now=now)
        res["new"] = f.get("new", 0)
        bad = f.get("resp") if not f["ok"] else None
    if bad is not None:
        res["ok"] = False
        if is_net_error(bad):
            sess.update(net_fail_until=time.time() + float(cfg.get("net_backoff_s", 30)))
    return res


def _remain(deadline, cap):
    if deadline is None:
        return cap
    return max(0.0, min(cap, deadline - time.time()))


def turn_end(engine, key, last_text, confirm=(), via="stop", may_offer=True, fetch=True, budget=None, now=None,
             turn_id=None):
    """턴 종료 훅의 한 번 호출. 순서: ① 어댑터가 찾은 수신 증거 반영(confirm) ② 이 턴의 답 결속·outbox 기록
    ③ 올리기·ack·엿보기 ④ 확인 안 된 낡은 offered 되돌리기 ⑤ (may_offer) 다음 글 한 건 offer.
    confirm = [(delivery_id, 증거 이름) 또는 (delivery_id, 증거 이름, 엔진 turn_id)…] — 증거 이름은 STRONG_EVIDENCE,
    또는 설정 weak_confirm 이 켜져 있을 때의 WEAK_EVIDENCE. turn_id = 지금 끝난 엔진 턴의 식별자(있으면).
    반환 {"active", "ok", "inject": 넣을 글|None, "delivery_id", "notice": 사용자 안내|None, "sent", "pending",
          "confirmed": [{delivery_id, evidence}], "rejected": [{delivery_id, evidence, reason}],
          "answer": bound|held|mirror|none|locked|write_failed}.
    ok:false = 이 턴의 처리 일부가 다음 기회로 미뤄졌다(잠금 실패·답 파일 쓰기 실패 — 답은 대기 파일/상태에 남는다)."""
    now = time.time() if now is None else now
    sess = Session(engine, key)
    res = {"active": False, "ok": True, "inject": None, "delivery_id": None, "notice": None, "sent": 0, "pending": 0,
           "confirmed": [], "rejected": [], "answer": "none"}
    if not sess.active():
        return res
    res["active"] = True
    cfg = load_config()
    api = Api(cfg)
    deadline = time.time() + float(budget if budget is not None else cfg.get("stop_budget_s", 8.0))
    for item in confirm:
        item = tuple(item)
        did, evidence = (item + (None, None))[:2]
        tid = item[2] if len(item) > 2 else None
        ok, why = confirm_delivery_ex(sess, did, evidence, now, tid, cfg)
        if ok:
            res["confirmed"].append({"delivery_id": did, "evidence": evidence})
        else:
            res["rejected"].append({"delivery_id": did, "evidence": evidence, "reason": why})
    fin = finish_turn(sess, cfg, last_text, now, turn_id=turn_id)
    res["answer"] = fin["answer"]
    res["ok"] = bool(fin["ok"])
    if sess.update(turn_active=False, stop_ts=time.time()) is None:     # 턴이 끝났다 → 조회해도 된다(처리 중 표시 stop_ts)
        res["ok"] = False
    res["sent"] = sync(sess, cfg, api, deadline, fetch=fetch, now=now)["sent"]
    requeue_stale(sess, cfg, now)
    # 결속이 어긋난 세션(다른 계정·주소로 등록된 채)에는 받아 둔 글도 넣지 않는다 — 다시 등록할 때까지 멈춘다.
    may_offer = may_offer and binding_ok(sess)
    d = offer_next(sess, cfg, via, now) if may_offer else {"text": None, "reason": "held", "capped": None,
                                                         "pending": inbox_count(sess)}
    res["pending"] = d.get("pending", 0)
    sess.update(stop_ts=0)
    if d.get("text"):
        res.update(inject=d["text"], delivery_id=d["delivery_id"])
        return res
    if d.get("capped") and not (sess.state() or {}).get("cap_notified"):
        sess.update(cap_notified=True)
        sess.log("capped", kind=d["capped"], pending=d.get("pending", 0))
        res["notice"] = cap_message(d["capped"], cfg, d.get("pending", 0))
        if time.time() < deadline:
            notify_status(sess, api, "waiting", reason="cap_" + d["capped"])
    return res


def waiter_run(engine, key, should_stop=None, sleep=time.sleep):
    """쉬는 창 대기(엔진 공용). 한 세션에 하나만 돈다(waiter.lock). 본체에 긴 대기 조회를 되풀이하며 받은 글을 저장하고
    (대기 중 모델 비용 0 · 조회가 곧 «연결됨» 생존 신호), 세션이 쉬고 있고 넣을 글이 있으면 한 건을 offer 해 돌려준다.
    세션이 일하는 중이거나 끝나지 않은 글이 있으면 조회하지 않고(수용량 0) 상태 알림으로만 생존을 알린다.
    should_stop() 이 참이면(예: 엔진 프로세스가 사라짐) 끝난다.
    반환 {"reason": "offer", "text", "delivery_id"} 또는 {"reason": "inactive|locked|off|ended|stopped|lifetime"}."""
    sess = Session(engine, key)
    if not sess.active():
        return {"reason": "inactive"}
    cfg = load_config()
    wait_s = wait_of(cfg)
    lock = FileLock(os.path.join(sess.dir, "waiter.lock"),
                    stale_s=wait_s + float(cfg.get("http_timeout_s", 4.0)) + 60.0)
    if not lock.acquire(0):
        return {"reason": "locked"}
    api = Api(cfg)
    started = time.time()
    tag0 = (sess.state() or {}).get("tag")
    backoff = 0.0
    last_beat = 0.0
    sess.log("waiter_start")
    try:
        while True:
            lock.heartbeat()
            now = time.time()
            st = sess.state()
            if not st or not st.get("enabled") or st.get("tag") != tag0:
                return {"reason": "off"}
            if st.get("ended"):
                return {"reason": "ended"}
            if should_stop is not None and should_stop():
                return {"reason": "stopped"}
            if now - started > float(cfg.get("waiter_max_s", 600000)):
                return {"reason": "lifetime"}
            cfg = load_config()
            busy = turn_busy(st, cfg, now)
            if not busy and binding_ok(sess, st):
                requeue_stale(sess, cfg, now)
                d = offer_next(sess, cfg, "wake", now)
                if d.get("text"):
                    notify_status(sess, api, "working")
                    return {"reason": "offer", "text": d["text"], "delivery_id": d["delivery_id"]}
                if d.get("capped") and not st.get("cap_notified"):
                    sess.update(cap_notified=True)
                    sess.log("capped", kind=d["capped"], pending=d.get("pending", 0))
                    notify_status(sess, api, "waiting", reason="cap_" + d["capped"])
            if not ensure_bound(sess):
                sleep(max(float(cfg.get("retry_base_s", 1.0)), 0.01) * 5)
                continue
            if outbox_pending(sess):
                outbox_flush(sess, api, cfg, time.time() + float(cfg.get("stop_budget_s", 8.0)))
            ack_flush(sess, api)            # delivered 재시도 + holding 갱신
            base = max(float(cfg.get("retry_base_s", 1.0)), 0.01)
            if busy or not has_capacity(sess):
                # 수용량 0: 일하는 중이거나 아직 끝나지 않은 글이 있다 → 조회하지 않는다(글은 본체가 보관).
                # 조회가 없으면 본체가 90초 뒤 «연결 끊김» 으로 보므로 상태 알림으로 생존을 알린다.
                if now - last_beat >= float(cfg.get("presence_every_s", 45.0)):
                    last_beat = now
                    notify_status(sess, api, "working" if busy else "waiting")
                sleep(max(0.01, float(cfg.get("idle_poll_s", 2.0))))
                continue
            t0 = time.time()
            r = inbox_fetch(sess, api, wait_s)
            last_beat = time.time()         # 조회가 곧 생존 신호
            took = time.time() - t0
            if not r.get("ok"):
                backoff = min(max(base, backoff * 2), float(cfg.get("retry_max_s", 30.0)))
                sleep(backoff)
            elif r.get("new", 0) == 0 and took < min(1.0, wait_s) * 0.5:
                # 긴 대기가 바로 빈 채로 끝났다 = 다른 조회가 대기 자리를 가져갔다(5-3 «1개 규칙») → 헛돌지 않게 쉰다.
                sleep(base)
                backoff = 0.0
            else:
                backoff = 0.0
                if st.get("net_fail_until"):
                    sess.update(net_fail_until=0)
    finally:
        lock.release()
        sess.log("waiter_end")


def waiter_alive(sess, cfg=None):
    cfg = cfg or load_config()
    lk = FileLock(os.path.join(sess.dir, "waiter.lock"),
                  stale_s=wait_of(cfg) + float(cfg.get("http_timeout_s", 4.0)) + 60.0)
    meta, alive = lk.info()
    return bool(meta is not None and alive)


# ───────────────────────── CLI ─────────────────────────
def _main(argv=None):
    import argparse
    p = argparse.ArgumentParser(prog="stplugin.py", description="세션톡 플러그인 공통 부품 CLI(엔진 훅이 얇게 부른다)")
    p.add_argument("cmd", choices=["claim", "register", "status", "on", "off", "leave", "mirror", "command",
                                   "user-prompt", "turn-end", "confirm", "open", "wait", "companion", "pump", "version"])
    p.add_argument("value", nargs="?")
    p.add_argument("--engine", default="claude", choices=ENGINES)
    p.add_argument("--session", default="")
    p.add_argument("--cwd", default=os.getcwd())
    p.add_argument("--confirm", action="append", default=[], metavar="DELIVERY_ID:증거[:TURN_ID]",
                   help="증거 이름은 STRONG_EVIDENCE 또는(weak_confirm 이 켜져 있으면) WEAK_EVIDENCE — 모르는 이름은 거부")
    p.add_argument("--turn-id", default=None, help="엔진이 주는 턴 식별자(있으면 답 결속에 쓴다)")
    p.add_argument("--input-prefix", action="append", default=None,
                   help="엔진이 기록·입력에 붙이는 고정 접두어(정확 일치 전에 떼어 낸다 · 여러 번 가능)")
    p.add_argument("--no-offer", action="store_true")
    p.add_argument("--no-fetch", action="store_true")
    p.add_argument("--via", default="stop")
    p.add_argument("--transcript", default="")
    p.add_argument("--max-s", type=float, default=3600.0)
    p.add_argument("--idle-receive", choices=["true", "false"], default="false",
                   help="이 엔진 어댑터가 쉬는 창에서도 글을 받을 수 있는가(등록 때 본체에 신고)")
    a = p.parse_args(argv)

    def emit(res):
        if res.get("line"):
            sys.stdout.write(scrub(res["line"]) + "\n")
        return 0 if res.get("ok", True) else 1

    def dump(obj):
        sys.stdout.write(scrub(json.dumps(obj, ensure_ascii=False)) + "\n")
        return 0

    caps = {"idle_receive": a.idle_receive == "true"}
    prefixes = tuple([""] + list(a.input_prefix or []))
    try:
        if a.cmd == "version":
            sys.stdout.write("%s spec %s\n" % (VERSION, SPEC_VERSION))
            return 0
        if a.cmd == "claim":        # 연결 코드는 인자 또는 stdin 첫 줄
            code = a.value if a.value is not None else sys.stdin.readline().strip()
            return emit(connect(a.engine, a.session, code, a.cwd, capabilities=caps))
        if a.cmd == "register":
            return emit(connect(a.engine, a.session, None, a.cwd, capabilities=caps))
        if a.cmd == "command":      # 규격 4절 인자 한 줄을 stdin 으로(셸을 거치지 않게)
            return emit(run_command(a.engine, a.session, sys.stdin.read().strip(), a.cwd, capabilities=caps))
        if a.cmd == "status":
            return emit(status(a.engine, a.session))
        if a.cmd in ("on", "off"):
            return emit(set_enabled(a.engine, a.session, a.cmd == "on"))
        if a.cmd == "mirror":
            return emit(set_mirror(a.engine, a.session, (a.value or "").lower() == "on"))
        if a.cmd == "leave":
            return emit(leave(a.engine, a.session))
        if a.cmd == "user-prompt":  # 입력 글은 stdin
            return dump(user_prompt(a.engine, a.session, sys.stdin.read(), turn_id=a.turn_id, prefixes=prefixes))
        if a.cmd == "open":
            sess = Session(a.engine, a.session)
            return dump({"deliveries": open_deliveries(sess) if sess.active() else []})
        if a.cmd == "confirm":
            did, _, ev = (a.value or "").partition(":")
            ok, why = confirm_delivery_ex(Session(a.engine, a.session), did, ev or "", turn_id=a.turn_id)
            return dump({"confirmed": ok, "reason": why})
        if a.cmd == "companion":    # 넣은 글의 턴을 따라다니는 보조 프로세스
            return 0 if turn_companion(a.engine, a.session, a.value or "", a.transcript, a.max_s,
                                       prefixes=prefixes) else 3
        if a.cmd == "turn-end":     # 마지막 답은 stdin
            pairs = [tuple((c.split(":", 2) + [""])[:3]) if c.count(":") >= 2 else tuple((c.split(":", 1) + [""])[:2])
                     for c in a.confirm]
            return dump(turn_end(a.engine, a.session, sys.stdin.read(), confirm=pairs, via=a.via,
                                 may_offer=not a.no_offer, fetch=not a.no_fetch, turn_id=a.turn_id))
        if a.cmd == "wait":
            r = waiter_run(a.engine, a.session)
            dump(r)
            return 2 if r.get("reason") == "offer" else 0
        if a.cmd == "pump":
            sess = Session(a.engine, a.session)
            if not sess.active():
                return dump({"active": False})
            cfg = load_config()
            r = sync(sess, cfg, deadline=time.time() + float(cfg.get("stop_budget_s", 8.0)), fetch=not a.no_fetch)
            r.update(active=True, inbox=inbox_count(sess), outbox=len(outbox_pending(sess)))
            return dump(r)
    except ValueError:
        sys.stderr.write("세션톡: " + ERR_TEXT["bad_session"] + "\n")
        return 2
    except Exception as exc:     # 예외 문구에는 종류 이름만(토큰·본문이 섞이지 않게)
        sys.stderr.write("세션톡 오류: %s\n" % type(exc).__name__)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(_main())

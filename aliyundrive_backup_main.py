#!/usr/bin/python
# coding: utf-8
# +-------------------------------------------------------------------
# | 宝塔Linux面板
# editor: Xiarou(15001904@qq.com tel:13132131321)
#+--------------------------------------------------------------------
#|   宝塔第三方应用 AliyunDrive_backup
#+--------------------------------------------------------------------

__all__ = ['aliyundrive_backup_main']

import sys
import os
import json
import time
import importlib.util
import uuid

basedir = os.path.abspath(os.path.dirname(__file__))
plugin_path = "/www/server/panel/plugin/aliyundrive_backup/"
try:
    os.chdir("/www/server/panel")
    sys.path.append("class/")
except Exception:
    os.chdir(os.path.join(basedir, '..', '..'))
    sys.path.append("class/")
    plugin_path = basedir.rstrip('/') + '/'

# 确保插件目录在 sys.path 中，方便直接 import mydb
if plugin_path not in sys.path:
    sys.path.append(plugin_path)

def _load_local_module(module_name, module_file):
    """
    (module_or_None, err_or_None)
    """
    try:
        if not os.path.exists(module_file):
            return None, "模块文件不存在: {}".format(module_file)
        spec = importlib.util.spec_from_file_location(module_name, module_file)
        if spec is None or spec.loader is None:
            return None, "无法创建 spec: {}".format(module_file)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod, None
    except Exception as e:
        return None, str(e)

def _load_backup_targets():
    """从插件目录读取当前文件。面板进程会缓存同名模块，更新后仍可能是旧的。"""
    path = os.path.join(plugin_path.rstrip("/"), "backup_targets.py")
    mod_name = "aliyundrive_backup_targets"
    sys.modules.pop(mod_name, None)
    cached = sys.modules.get("backup_targets")
    cached_file = getattr(cached, "__file__", "") or ""
    if plugin_path.rstrip("/") in cached_file.replace("\\", "/"):
        sys.modules.pop("backup_targets", None)
    mod, err = _load_local_module(mod_name, path)
    if mod is None:
        print("加载 backup_targets 失败: {}".format(err))
    return mod

backup_targets = _load_backup_targets()

try:
    import requests
    import urllib3
    # 禁用 SSL 警告
    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
except ImportError:
    # 在宝塔环境中请确保已安装 requests（pip install requests）
    requests = None
    urllib3 = None

try:
    import public
except ImportError:
    public = None

mydb, _mydb_err = _load_local_module(
    "aliyundrive_backup_mydb",
    os.path.join(plugin_path.rstrip("/"), "mydb.py")
)


def _state_file(name):
    legacy = plugin_path.rstrip("/")
    if mydb and hasattr(mydb, "migrate_plugin_file"):
        return mydb.migrate_plugin_file(name, legacy)
    return os.path.join(legacy, name)


def _db_file():
    return _state_file("aliyundrive_backup.db")


TOKEN_FILE = _state_file("token.json")
SERVER_ID_FILE = _state_file("server_id.json")


BASE_URL = "https://openapi.alipan.com"  # 阿里云盘官方接口地址（用于文件上传等）
PROXY_URL = "https://alipanbackup.openapi.apii.cn"  # 中转接口地址（用于授权登录）
DEFAULT_EXCLUDE_DIRS = (
    "node_modules",
    ".git",
    ".svn",
    ".hg",
    "__pycache__",
    ".cache",
    "cache",
    ".npm",
    ".yarn",
    ".next",
    ".nuxt",
    ".turbo",
    ".parcel-cache",
    "bower_components",
)


def default_exclude_dirs_text():
    return "\n".join(DEFAULT_EXCLUDE_DIRS)


def effective_exclude_dirs(raw):
    """没保存过排除目录时，用上面的默认名单。一行一个目录名。"""
    text = str(raw or "").replace("\r\n", "\n").replace("\r", "\n").strip()
    if not text or text == "None":
        text = default_exclude_dirs_text()
    return [line.strip() for line in text.split("\n") if line.strip()]
UPDATE_HOST = "alipanbackup.openapi.apii.cn"
UPDATE_KEEP = {"token.json", "server_id.json", "aliyundrive_backup.db"}
UPDATE_MAX_BYTES = 20 * 1024 * 1024

def _looks_like_ip(value):
    text = str(value or "").strip()
    if not text or " " in text or "/" in text:
        return False
    if text.count(".") == 3:
        parts = text.split(".")
        return all(part.isdigit() and 0 <= int(part) <= 255 for part in parts)
    return text.count(":") >= 2


def _server_ip():
    """面板上的服务器 IP。云盘目录名用它，不用主机名。"""
    if public is not None:
        for name in ("GetLocalIp", "get_ip", "get_server_ip"):
            func = getattr(public, name, None)
            if not callable(func):
                continue
            try:
                value = str(func() or "").strip()
            except Exception:
                value = ""
            if _looks_like_ip(value):
                return value
    try:
        with open("/www/server/panel/data/iplist.txt", "r", encoding="utf-8") as handle:
            line = handle.readline().strip()
        if _looks_like_ip(line):
            return line
    except Exception:
        pass
    try:
        import socket
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.connect(("114.114.114.114", 80))
            value = sock.getsockname()[0]
        finally:
            sock.close()
        if _looks_like_ip(value):
            return value
    except Exception:
        pass
    return "0.0.0.0"


def _backup_clock(server_id=None):
    """每天凌晨 2 点，分钟按服务器标识错开，避免多台同时上传。"""
    import hashlib
    ident = str(server_id if server_id is not None else _get_server_id() or "panel")
    minute = int(hashlib.sha256(ident.encode("utf-8")).hexdigest()[:8], 16) % 60
    return 2, minute


def _panel_title(config_path=None):
    """
    宝塔面板别名，也就是浏览器标题。
    保存在 /www/server/panel/config/config.json 的 title。
    读不到时再用主机名。
    """
    path = config_path or "/www/server/panel/config/config.json"
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f) or {}
        title = data.get("title")
        if isinstance(title, str):
            title = " ".join(title.replace("\r", " ").replace("\n", " ").split())
            if title:
                return title[:80]
    except Exception:
        pass
    try:
        import socket
        return socket.gethostname() or ""
    except Exception:
        return ""

def _version_parts(value):
    parts = []
    for item in str(value or "").strip().split("."):
        digits = ""
        for ch in item:
            if ch.isdigit():
                digits += ch
            else:
                break
        parts.append(int(digits) if digits else 0)
    return parts

def _version_newer(latest, current):
    left = _version_parts(latest)
    right = _version_parts(current)
    width = max(len(left), len(right))
    left.extend([0] * (width - len(left)))
    right.extend([0] * (width - len(right)))
    return left > right

def _read_local_version():
    version = "1.0"
    try:
        info_file = os.path.join(plugin_path, "info.json")
        with open(info_file, "r", encoding="utf-8") as f:
            info_data = json.load(f) or {}
        version = str(info_data.get("versions") or version)
    except Exception:
        pass
        return version

def _proxy_headers(server_id=None):
    sid = server_id or _get_server_id()
    return {
        "X-BT-Server-ID": sid,
        "X-BT-Plugin-Version": _read_local_version(),
    }

def _report_plugin_version():
    """告诉中转站当前插件版本。失败不影响登录和备份。"""
    if requests is None:
        return
    try:
        server_id = _get_server_id()
        requests.post(
            PROXY_URL + "/report_version.php",
            json={"server_id": server_id, "plugin_version": _read_local_version()},
            headers=_proxy_headers(server_id),
            timeout=8,
            verify=False,
        )
    except Exception:
        pass

def _update_zip_members(zf):
    files = []
    for info in zf.infolist():
        if info.is_dir():
            continue
        raw = (info.filename or "").replace("\\", "/")
        parts = [part for part in raw.split("/") if part not in ("", ".")]
        if not parts or any(part == ".." for part in parts):
            raise ValueError("压缩包路径不安全")
        if raw.startswith("/"):
            raise ValueError("压缩包路径不安全")
        files.append((info, parts))
    if not files:
        raise ValueError("压缩包是空的")
    strip = None
    if all(len(parts) > 1 for _, parts in files):
        roots = {parts[0] for _, parts in files}
        if len(roots) == 1:
            strip = next(iter(roots))
    selected = []
    seen = set()
    for info, parts in files:
        if strip and parts[0] == strip:
            parts = parts[1:]
        if len(parts) != 1:
            continue
        name = parts[0]
        if name in UPDATE_KEEP or name.startswith(".") or name in seen:
            continue
        lower = name.lower()
        if lower.endswith((".db", ".pyc", ".tmp", ".log")):
            continue
        allowed = lower.endswith((".py", ".html", ".json", ".sh", ".md", ".txt", ".png", ".jpg")) or name.upper() == "LICENSE"
        if not allowed:
            continue
        if info.file_size > 5 * 1024 * 1024:
            raise ValueError("压缩包里的文件过大: {}".format(name))
        selected.append((info, name))
        seen.add(name)
    if "aliyundrive_backup_main.py" not in seen or "info.json" not in seen:
        raise ValueError("压缩包里没有插件主程序")
    return selected

def _apply_update_zip(zf, dest):
    import shutil
    import tempfile
    members = _update_zip_members(zf)
    dest_real = os.path.realpath(dest)
    os.makedirs(dest_real, exist_ok=True)
    stage = tempfile.mkdtemp(prefix=".update_", dir=dest_real)
    written = []
    try:
        for info, name in members:
            target = os.path.realpath(os.path.join(stage, name))
            if not target.startswith(dest_real + os.sep):
                raise ValueError("压缩包路径不安全")
            with open(target, "wb") as handle:
                handle.write(zf.read(info))
            written.append(name)
        for name in written:
            os.replace(os.path.join(stage, name), os.path.join(dest_real, name))
    finally:
        shutil.rmtree(stage, ignore_errors=True)
    return written

def _check_update_url(url):
    from urllib.parse import urlparse
    parsed = urlparse(str(url or "").strip())
    host = (parsed.hostname or "").lower()
    if parsed.scheme != "https" or host != UPDATE_HOST:
        raise ValueError("更新地址不在插件发布站")
    if not parsed.path.lower().endswith(".zip"):
        raise ValueError("更新包不是 zip")
    return parsed.geturl()

def _download_and_apply_update(url, dest):
    import tempfile
    import zipfile
    checked = _check_update_url(url)
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".zip")
    tmp_name = tmp.name
    try:
        total = 0
        with requests.get(checked, stream=True, timeout=(10, 60), verify=True, allow_redirects=False) as resp:
            if resp.status_code != 200:
                raise ValueError("下载更新包失败，HTTP {}".format(resp.status_code))
            for chunk in resp.iter_content(64 * 1024):
                if not chunk:
                    continue
                total += len(chunk)
                if total > UPDATE_MAX_BYTES:
                    raise ValueError("更新包过大")
                tmp.write(chunk)
        tmp.close()
        if total < 32:
            raise ValueError("更新包内容不完整")
        with zipfile.ZipFile(tmp_name) as zf:
            return _apply_update_zip(zf, dest)
    finally:
        try:
            tmp.close()
        except Exception:
            pass
        try:
            os.remove(tmp_name)
        except Exception:
            pass

def _get_server_id():
    """
    获取本服务器唯一标识（持久化 UUID）。
    - 同一台宝塔面板稳定不变
    - 不依赖 IP（避免 NAT/CDN/反代误判）
    """
    try:
        os.makedirs(os.path.dirname(SERVER_ID_FILE), exist_ok=True)
        if os.path.exists(SERVER_ID_FILE):
            with open(SERVER_ID_FILE, "r", encoding="utf-8") as f:
                data = json.load(f) or {}
                sid = data.get("server_id")
                if sid and isinstance(sid, str):
                    sid = sid.strip()
                    if sid:
                        return sid
        sid = str(uuid.uuid4())
        with open(SERVER_ID_FILE, "w", encoding="utf-8") as f:
            json.dump({"server_id": sid, "create_time": int(time.time())}, f, ensure_ascii=False, indent=2)
        return sid
    except Exception:
        # 极端情况下退化：每次随机（不影响登录，只影响 viewer 聚合展示）
        return str(uuid.uuid4())


def _load_token():
    if not os.path.exists(TOKEN_FILE):
        return None
    try:
        with open(TOKEN_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def _save_token(data, reset_drive=False):
    """
    保存 token，并在本地补充 expires_at / update_time 字段，便于后续自动刷新。
    data: 中转接口返回的 data，通常包含 access_token / refresh_token / expires_in 等。
    reset_drive=True 用于重新扫码：丢掉上一账号缓存的 drive / 授权目录。
    刷新 token 时中转接口经常不带回 drive 字段，默认合并本地已有值。
    """
    try:
        if not isinstance(data, dict):
            data = {}
        preserve_keys = (
            "refresh_token",
            "default_drive_id",
            "backup_drive_id",
            "resource_drive_id",
            "folder_id",
            "effective_drive_id",
            "drive_verified",
        )
        if reset_drive:
            for key in preserve_keys:
                if key != "refresh_token":
                    data.pop(key, None)
        else:
            old = _load_token() or {}
            if isinstance(old, dict):
                for key in preserve_keys:
                    new_val = data.get(key)
                    old_val = old.get(key)
                    if new_val in (None, "") and old_val not in (None, ""):
                        data[key] = old_val
        now = int(time.time())
        # 兼容字符串/浮点类型
        expires_in = data.get("expires_in")
        try:
            expires_in_int = int(float(expires_in)) if expires_in is not None else 0
        except Exception:
            expires_in_int = 0
        if expires_in_int <= 0:
            # 默认按 2 小时处理，预留 5 分钟刷新窗口
            expires_in_int = 7200
        # 记录最近一次写入时间 & 预估过期时间（提前 5 分钟）
        data["expires_in"] = expires_in_int
        data["update_time"] = now
        # 提前 300 秒刷新，避免边界问题
        data["expires_at"] = now + expires_in_int

        os.makedirs(os.path.dirname(TOKEN_FILE), exist_ok=True)
        with open(TOKEN_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        return {"status": False, "msg": "保存 token 失败: {}".format(e)}
    return {"status": True, "msg": "ok"}


def _get_valid_token(auto_refresh=True, force_refresh=False):
    """
    获取一个“可用”的 token：
    - 若本地没有 token，返回错误
    - 若 token 即将过期或已过期，并且存在 refresh_token，则通过中转接口自动刷新
    - force_refresh=True 时跳过过期判断，直接尝试用 refresh_token 刷新（用于 401 后重试）
    - 刷新成功后会重新写入 TOKEN_FILE
    返回 (token_info, err)，err 为 None 或 {'status': False, 'msg': '...'}
    """
    token_info = _load_token()
    if not token_info:
        return None, _public_return(False, "尚未登录，请先扫码登录。")

    refresh_token = token_info.get("refresh_token")
    if not refresh_token:
        return None, _public_return(False, "登录状态已过期（无 refresh_token），请重新扫码登录。")

    if not force_refresh:
        now = int(time.time())
        # 计算过期时间：优先 expires_at，其次 update_time + expires_in
        expires_at = token_info.get("expires_at")
        if not isinstance(expires_at, (int, float)):
            try:
                expires_in = int(float(token_info.get("expires_in", 0)))
            except Exception:
                expires_in = 0
            update_time = token_info.get("update_time")
            if isinstance(update_time, (int, float)) and expires_in > 0:
                expires_at = int(update_time) + int(expires_in)
            else:
                expires_at = None
        # 如果还有足够时间，直接返回（预留 5 分钟刷新窗口）
        if expires_at and now < int(expires_at) - 300:
            return token_info, None
        if not auto_refresh:
            return None, _public_return(False, "登录状态已过期，请重新扫码登录。")

    if requests is None:
        return None, _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")

    # 尝试通过中转接口刷新 token
    try:
        server_id = _get_server_id()
        url = PROXY_URL + "/refresh_token"
        payload = {
            "refresh_token": refresh_token,
            "server_id": server_id,
        }
        headers = _proxy_headers(server_id)
        resp = requests.post(url, json=payload, headers=headers, timeout=10, verify=False)
        if resp.status_code != 200:
            # 尝试解析错误信息，便于排查
            err_msg = ""
            try:
                err_json = resp.json()
                err_code = err_json.get("code")
                err_message = err_json.get("message")
                err_msg = "code={}, message={}".format(err_code, err_message)
            except Exception:
                try:
                    err_msg = resp.text
                except Exception:
                    err_msg = ""
            return None, _public_return(
                False,
                "刷新 access_token 失败，HTTP 状态码: {}，响应: {}".format(resp.status_code, err_msg),
            )

        result = resp.json()
        if not result.get("status"):
            msg = result.get("msg", "未知错误")
            hint = " 若长期未使用，refresh_token 可能已失效，请到插件内重新扫码登录。" if "expired" in str(msg).lower() or "token" in str(msg).lower() else ""
            return None, _public_return(False, "刷新 access_token 失败: {}{}".format(msg, hint))

        data = result.get("data") or {}
        if not data.get("access_token"):
            return None, _public_return(False, "刷新 access_token 失败: 返回数据中缺少 access_token，请重新扫码登录。")

        save_res = _save_token(data)
        if not save_res["status"]:
            return None, save_res

        return data, None
    except Exception as e:
        return None, _public_return(False, "刷新 access_token 异常: {}".format(e))


def _public_return(status, msg, data=None):
    """
    """
    res = {"status": status, "msg": msg}
    if data is not None:
        res["data"] = data
    return res


# 阿里云盘除最后一片外，分片大小需一致。16MB 是 64KB 的整数倍，单文件最多 10000 片。
UPLOAD_PART_SIZE = 16 * 1024 * 1024
UPLOAD_PART_ALIGN = 64 * 1024
UPLOAD_MAX_PARTS = 10000


def _plan_upload_parts(file_size, part_size=UPLOAD_PART_SIZE, max_parts=UPLOAD_MAX_PARTS, align=UPLOAD_PART_ALIGN):
    """返回 (分片数, 分片大小)。最后一片可以比分片大小短。"""
    file_size = int(file_size or 0)
    if file_size <= 0:
        return 1, part_size
    count = (file_size + part_size - 1) // part_size
    if count <= max_parts:
        return int(count), int(part_size)
    part_size = (file_size + max_parts - 1) // max_parts
    if align > 1 and part_size % align:
        part_size = ((part_size + align - 1) // align) * align
    count = (file_size + part_size - 1) // part_size
    while count > max_parts:
        part_size += align if align > 1 else 1
        count = (file_size + part_size - 1) // part_size
    return int(count), int(part_size)


def _path_is_inside(root_real, target_real):
    """target 的真实路径必须落在 root 内，避免符号链接把站外文件打进压缩包。"""
    root_real = os.path.normcase(os.path.abspath(root_real))
    target_real = os.path.normcase(os.path.abspath(target_real))
    try:
        return os.path.commonpath([root_real, target_real]) == root_real
    except ValueError:
        return False


def _normalize_ext_set(ext_map):
    if isinstance(ext_map, set):
        return ext_map
    result = set()
    for item in ext_map or []:
        text = str(item).strip().lower()
        if text.startswith("."):
            text = text[1:]
        if text:
            result.add(text)
    return result


def _safe_text(value):
    try:
        return str(value).encode("utf-8", errors="replace").decode("utf-8", errors="replace")
    except Exception:
        return ""


def _resp_err_text(resp):
    try:
        err_json = resp.json()
        return "code={}, message={}".format(err_json.get("code"), err_json.get("message") or err_json.get("msg"))
    except Exception:
        try:
            return resp.text
        except Exception:
            return ""


def _bearer_headers(access_token):
    return {
        "Authorization": "Bearer {}".format(access_token),
        "Content-Type": "application/json;charset=utf-8",
    }


def _flag_on(value, default=False):
    if value is None:
        return default
    text = str(value).strip().lower()
    if text in ("", "none"):
        return default
    return text in ("1", "true", "on", "yes")


def _clip_utf8(text, limit):
    raw = str(text or "").replace("\r", "").replace("\x00", "")
    encoded = raw.encode("utf-8")
    if len(encoded) <= limit:
        return raw
    clipped = encoded[:max(0, limit - 3)].decode("utf-8", errors="ignore")
    return clipped + "..."


def validate_webhook_url(url):
    """只接受 http/https，避免把通知打到 file 或其他本地协议。"""
    url = str(url or "").strip()
    if not url:
        return False, "Webhook 地址为空"
    if len(url) > 2000:
        return False, "Webhook 地址过长"
    if any(ch in url for ch in ("\r", "\n", "\x00", " ")):
        return False, "Webhook 地址不能包含空格或换行"
    try:
        from urllib.parse import urlparse
        parsed = urlparse(url)
    except Exception:
        return False, "Webhook 地址无法解析"
    if parsed.scheme not in ("http", "https"):
        return False, "Webhook 地址只支持 http 或 https"
    if not parsed.hostname:
        return False, "Webhook 地址缺少主机名"
    return True, url


def mask_webhook_url(url):
    """日志里只留主机和路径，去掉 key 等查询参数。"""
    try:
        from urllib.parse import urlparse, urlunparse
        parsed = urlparse(str(url or "").strip())
        if not parsed.scheme or not parsed.netloc:
            return "(invalid url)"
        return urlunparse((parsed.scheme, parsed.netloc, parsed.path, "", "", ""))
    except Exception:
        return "(invalid url)"


class WebhookNotifier(object):
    """
    备份通知。
    - 失败、异常、警告立刻发送，避免长任务结束前无人知道
    - 成功先攒着，结束时合并成一条，避免企业微信每分钟 20 条的限制
    - 任务结束再发一条汇总
    - 通知本身失败只打日志，不影响备份结果
    """

    def __init__(self, settings):
        self.settings = settings or {}
        self.items = []
        self.successes = []
        self.failures = []
        self.exceptions = []
        self.warnings = []
        self.started = time.time()
        self._finished = False
        self._url_warned = False
        self._last_http = 0
        self.transport = None
        self.host = _panel_title()

    @classmethod
    def from_main(cls, backup_main):
        def raw(key, default):
            return backup_main._get_config_value(key, default)

        kind = str(raw("webhook_type", "wecom") or "wecom").strip()
        if kind not in ("wecom", "generic"):
            kind = "wecom"
        return cls({
            "enabled": _flag_on(raw("webhook_enabled", "0"), False),
            "type": kind,
            "url": str(raw("webhook_url", "") or "").strip(),
            "on_success": _flag_on(raw("webhook_on_success", "1"), True),
            "on_failure": _flag_on(raw("webhook_on_failure", "1"), True),
            "on_exception": _flag_on(raw("webhook_on_exception", "1"), True),
            "on_summary": _flag_on(raw("webhook_on_summary", "1"), True),
            "mention_all": _flag_on(raw("webhook_mention_all", "0"), False),
        })

    def _ready(self):
        if not self.settings.get("enabled"):
            return False
        ok, _url = validate_webhook_url(self.settings.get("url"))
        if ok:
            return True
        if not self._url_warned:
            self._url_warned = True
            print("Webhook 已启用但地址无效，跳过通知")
        return False

    def record(self, level, title, content, target="", target_type=""):
        if not self.settings.get("enabled"):
            return
        item = {
            "level": level,
            "title": title,
            "content": _clip_utf8(content, 800),
            "target": str(target or ""),
            "target_type": str(target_type or ""),
        }
        self.items.append(item)
        if level == "success":
            self.successes.append(item)
            return
        if level == "warning":
            self.warnings.append(item)
            if self.settings.get("on_failure"):
                self._send_item(item, mention=True)
            return
        if level == "exception":
            self.exceptions.append(item)
            if self.settings.get("on_exception"):
                self._send_item(item, mention=True)
            return
        self.failures.append(item)
        if self.settings.get("on_failure"):
            self._send_item(item, mention=True)

    def finish(self):
        if self._finished:
            return
        self._finished = True
        if not self.settings.get("enabled") or not self._ready():
            return
        if self.successes and self.settings.get("on_success"):
            self._send_success_batch()
        if self.settings.get("on_summary"):
            self._send_summary()

    def _send_item(self, item, mention=False):
        event = {
            "success": "backup_success",
            "failure": "backup_failure",
            "exception": "backup_exception",
            "warning": "backup_warning",
        }.get(item.get("level"), "backup_notice")
        self._send(
            item.get("level"),
            event,
            item.get("title"),
            item.get("content"),
            item.get("target"),
            item.get("target_type"),
            mention=mention,
        )

    def _send_success_batch(self):
        lines = []
        for item in self.successes:
            target = item.get("target") or "未命名"
            detail = item.get("content") or ""
            lines.append("- {} {}".format(target, detail).strip())
        groups = _split_lines(lines, 1400)
        total = len(groups)
        for index, group in enumerate(groups, 1):
            title = "备份成功（{}）".format(len(self.successes))
            if total > 1:
                title = "备份成功（{}，{}/{}）".format(len(self.successes), index, total)
            self._send("success", "backup_success", title, "\n".join(group), target_type="job", mention=False)

    def _send_summary(self):
        elapsed = max(0, int(time.time() - self.started))
        minutes, seconds = divmod(elapsed, 60)
        fail_lines = []
        for item in self.failures + self.exceptions:
            target = item.get("target") or "任务"
            detail = _clip_utf8(item.get("content") or item.get("title") or "", 120)
            fail_lines.append("- {}：{}".format(target, detail))
        extra_note = ""
        if len(fail_lines) > 15:
            extra_note = "\n另有 {} 条未展开".format(len(fail_lines) - 15)
            fail_lines = fail_lines[:15]
        if self.failures or self.exceptions:
            title = "备份任务结束（有失败）"
        elif self.warnings:
            title = "备份任务结束（有警告）"
        elif self.successes:
            title = "备份任务结束（全部成功）"
        else:
            title = "备份任务结束（本次没有备份）"
        content = "耗时：{}分{}秒\n成功：{}\n失败：{}\n异常：{}\n警告：{}".format(
            minutes, seconds, len(self.successes), len(self.failures), len(self.exceptions), len(self.warnings)
        )
        if fail_lines:
            content += "\n失败项：\n" + "\n".join(fail_lines) + extra_note
        warn_lines = []
        for item in self.warnings[:5]:
            target = item.get("target") or "任务"
            detail = _clip_utf8(item.get("content") or item.get("title") or "", 120)
            warn_lines.append("- {}：{}".format(target, detail))
        if warn_lines:
            content += "\n警告项：\n" + "\n".join(warn_lines)
        elif not self.items:
            content += "\n没有启用的站点或数据库备份。"
        self._send(
            "summary",
            "backup_summary",
            title,
            content,
            target_type="job",
            mention=False,
            extra={
                "success": len(self.successes),
                "failure": len(self.failures),
                "exception": len(self.exceptions),
                "warning": len(self.warnings),
                "elapsed_seconds": elapsed,
            },
        )

    def _send(self, level, event, title, content, target="", target_type="", mention=False, extra=None):
        if not self._ready():
            return False, "通知未启用或地址无效"
        content = _clip_utf8(content, 1500)
        now_text = time.strftime("%Y-%m-%d %H:%M:%S")
        if self.settings.get("type") == "wecom":
            lines = []
            if self.host:
                lines.append("主机：{}".format(self.host))
            if target:
                lines.append("对象：{}".format(target))
            if content:
                lines.append(content)
            lines.append("时间：{}".format(now_text))
            text = _clip_utf8("【阿里云盘备份】{}\n{}".format(title, "\n".join(lines)), 1900)
            body = {"msgtype": "text", "text": {"content": text}}
            if mention and self.settings.get("mention_all"):
                body["text"]["mentioned_list"] = ["@all"]
        else:
            body = {
                "source": "aliyundrive_backup",
                "event": event,
                "level": level,
                "title": title,
                "content": content,
                "host": self.host,
                "time": now_text,
                "target": target,
                "target_type": target_type,
            }
            if extra:
                body["detail"] = extra
        try:
            ok, msg = self._deliver(body)
        except Exception as e:
            ok, msg = False, str(e)
        if ok:
            print("Webhook 已发送：{}".format(title))
        else:
            print("Webhook 发送失败：{} ({})".format(title, _clip_utf8(msg, 300)))
        return ok, msg

    def _deliver(self, body):
        if self.transport is not None:
            return self.transport(body)
        if requests is None:
            return False, "未安装 requests，无法发送 Webhook"
        self._pace()
        last = "发送失败"
        for attempt in range(2):
            try:
                resp = self._request(body)
                ok, msg, retry = self._interpret(resp)
                if ok:
                    return True, "ok"
                last = msg
                if not retry or attempt == 1:
                    return False, msg
            except Exception as e:
                last = str(e)
                if attempt == 1:
                    return False, last
            time.sleep(3)
        return False, last

    def _pace(self):
        """企业微信机器人大约每分钟 20 条，发送间隔至少 3 秒。"""
        wait = 3.0 - (time.time() - self._last_http)
        if self._last_http and wait > 0:
            time.sleep(wait)
        self._last_http = time.time()

    def _request(self, body):
        payload = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers = {"Content-Type": "application/json; charset=utf-8"}
        url = self.settings.get("url")
        try:
            return requests.post(url, data=payload, headers=headers, timeout=(5, 10), verify=True, allow_redirects=False)
        except requests.exceptions.SSLError:
            if self.settings.get("type") == "wecom":
                raise
            print("通用 Webhook 证书校验失败，改为不校验证书重试一次：{}".format(mask_webhook_url(url)))
            return requests.post(url, data=payload, headers=headers, timeout=(5, 10), verify=False, allow_redirects=False)

    def _interpret(self, resp):
        if self.settings.get("type") == "wecom":
            data = {}
            try:
                data = resp.json() or {}
            except Exception:
                data = {}
            errcode = data.get("errcode")
            if resp.status_code == 200 and errcode == 0:
                return True, "ok", False
            retry = errcode == 45009 or resp.status_code == 429
            return False, "企业微信 errcode={} errmsg={} http={}".format(
                errcode, data.get("errmsg"), resp.status_code
            ), retry
        if 200 <= resp.status_code < 300:
            return True, "ok", False
        return False, "Webhook HTTP {} {}".format(resp.status_code, _clip_utf8(getattr(resp, "text", ""), 180)), resp.status_code == 429


def _split_lines(lines, max_bytes):
    groups = []
    current = []
    current_len = 0
    for line in lines:
        line_len = len(str(line).encode("utf-8")) + 1
        if current and current_len + line_len > max_bytes:
            groups.append(current)
            current = [line]
            current_len = line_len
        else:
            current.append(line)
            current_len += line_len
    if current:
        groups.append(current)
    return groups or [[]]


def _webhook_settings_from_get(get):
    """校验并整理要写入 conf 的通知配置。出错时返回 (None, msg)。"""
    enabled = "1" if _flag_on(getattr(get, "webhook_enabled", "0"), False) else "0"
    kind = str(getattr(get, "webhook_type", None) or "wecom").strip()
    if kind not in ("wecom", "generic"):
        return None, "不支持的 Webhook 类型"
    url = str(getattr(get, "webhook_url", "") or "").strip()
    if enabled == "1" and not url:
        return None, "启用通知时必须填写 Webhook 地址"
    if url:
        ok, url_or_err = validate_webhook_url(url)
        if not ok:
            return None, url_or_err
        url = url_or_err
    return {
        "webhook_enabled": enabled,
        "webhook_type": kind,
        "webhook_url": url,
        "webhook_on_success": "1" if _flag_on(getattr(get, "webhook_on_success", "1"), True) else "0",
        "webhook_on_failure": "1" if _flag_on(getattr(get, "webhook_on_failure", "1"), True) else "0",
        "webhook_on_exception": "1" if _flag_on(getattr(get, "webhook_on_exception", "1"), True) else "0",
        "webhook_on_summary": "1" if _flag_on(getattr(get, "webhook_on_summary", "1"), True) else "0",
        "webhook_mention_all": "1" if _flag_on(getattr(get, "webhook_mention_all", "0"), False) else "0",
    }, None


class _DummySql(object):
    """当 mydb 加载失败时的降级对象，避免插件直接崩溃，并返回明确错误信息。"""
    def __init__(self, err):
        self._err = err or "未知错误"

    def table(self, table):
        self._table = table
        return self

    def where(self, *args, **kwargs):
        return self

    def field(self, *args, **kwargs):
        return self

    def order(self, *args, **kwargs):
        return self

    def limit(self, *args, **kwargs):
        return self

    def select(self):
        return "error: mydb 加载失败: {}".format(self._err)

    def add(self, *args, **kwargs):
        return "error: mydb 加载失败: {}".format(self._err)

    def delete(self, *args, **kwargs):
        return "error: mydb 加载失败: {}".format(self._err)

    def find(self):
        return None


def _ensure_panel_backup_channel():
    """
    写入面板云存储列表。计划任务里的网站、数据库、目录，以及走这条通道的 Docker 备份，
    才能在「备份到」里选中阿里云盘。
    """
    lib_file = "/www/server/panel/data/libList.conf"
    if not os.path.isfile(lib_file):
        return
    try:
        with open(lib_file, "r", encoding="utf-8") as handle:
            raw = handle.read().strip()
        data = json.loads(raw) if raw else []
    except Exception:
        return
    if not isinstance(data, list):
        return
    for item in data:
        if isinstance(item, dict) and item.get("opt") == "aliyundrive_backup":
            return
    data.append({
        "name": "阿里云盘",
        "type": "计划任务",
        "ps": "将网站、数据库、目录和 Docker 备份上传到阿里云盘",
        "status": True,
        "opt": "aliyundrive_backup",
        "module": "aliyundrive_backup",
        "script": "aliyundrive_backup",
        "help": "https://www.aa1.cn",
        "key": "",
        "secret": "",
        "bucket": "BTBackup",
        "domain": "",
        "check": ["/www/server/panel/plugin/aliyundrive_backup/aliyundrive_backup_main.py"],
    })
    tmp_file = lib_file + ".aliyundrive.tmp"
    with open(tmp_file, "w", encoding="utf-8") as handle:
        json.dump(data, handle, ensure_ascii=False, indent=2)
    os.replace(tmp_file, lib_file)


def _publish_plugin_icon():
    """把插件目录里的 icon.png 拷到面板软件列表用的图标位置。"""
    src = os.path.join(plugin_path.rstrip("/"), "icon.png")
    if not os.path.isfile(src):
        return
    dst_dir = "/www/server/panel/BTPanel/static/img/soft_ico"
    if not os.path.isdir(dst_dir):
        return
    dst = os.path.join(dst_dir, "ico-aliyundrive_backup.png")
    if os.path.isfile(dst):
        try:
            if os.path.getsize(dst) == os.path.getsize(src):
                return
        except OSError:
            pass
    import shutil
    shutil.copyfile(src, dst)


class aliyundrive_backup_main:
    """
    宝塔第三方应用主类
    """

    def __init__(self):
        if mydb is None or not hasattr(mydb, "Sql"):
            self._db = _DummySql(_mydb_err or "mydb.Sql 不存在")
        else:
            self._db = mydb.Sql()
        try:
            _ensure_panel_backup_channel()
        except Exception as e:
            print("注册阿里云盘备份通道失败: {}".format(e))
        try:
            _publish_plugin_icon()
        except Exception as e:
            print("恢复插件图标失败: {}".format(e))

    # ------------------ 通用 DB 工具 ------------------ #
    def Db(self, table):
        """
        获取 sqlite 表操作对象，目前主要用于：web (站点备份配置)
        """
        return self._db.table(table)

    def _probe_drive_file(self, access_token, drive_id, file_id):
        """
        确认 file_id 是否在该 drive 上。
        返回 True / False / None。None 表示网络或服务异常，不能当成「不在这个盘」。
        """
        if requests is None or not access_token or not drive_id or not file_id:
            return None
        try:
            url = BASE_URL + "/adrive/v1.0/openFile/get"
            resp = requests.post(
                url,
                headers=_bearer_headers(access_token),
                json={"drive_id": drive_id, "file_id": file_id},
                timeout=10,
            )
            if resp.status_code == 200:
                return True
            # 401 无法判断目录在哪个盘；403/404 才说明这个 drive 不包含该文件
            if resp.status_code == 401:
                return None
            if resp.status_code in (400, 403, 404):
                return False
            return None
        except Exception:
            return None

    # 内部工具：确保 token 中带有可用的 effective_drive_id
    def _ensure_drive_info(self, token_info):
        if not token_info:
            return None, _public_return(False, "尚未登录，请先扫码登录。")

        if token_info.get("drive_verified") and token_info.get("effective_drive_id"):
            return token_info, None

        access_token = token_info.get("access_token")
        if not access_token:
            return None, _public_return(False, "token 信息中缺少 access_token，请重新扫码登录。")

        if requests is None:
            return None, _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")

        try:
            url = BASE_URL + "/adrive/v1.0/user/getDriveInfo"
            resp = requests.post(url, headers=_bearer_headers(access_token), json={}, timeout=10)
            if resp.status_code != 200:
                return None, _public_return(
                    False,
                    "获取用户 drive 信息失败，HTTP 状态码: {}，响应: {}".format(resp.status_code, _resp_err_text(resp))
                )
            info = resp.json()
            default_drive_id = info.get("default_drive_id")
            backup_drive_id = info.get("backup_drive_id")
            resource_drive_id = info.get("resource_drive_id")
            folder_id = info.get("folder_id")

            token_info["default_drive_id"] = default_drive_id
            token_info["backup_drive_id"] = backup_drive_id
            token_info["resource_drive_id"] = resource_drive_id
            token_info["folder_id"] = folder_id

            candidates = []
            for drive_id in (info.get("drive_id"), backup_drive_id, resource_drive_id, default_drive_id):
                if drive_id and drive_id not in candidates:
                    candidates.append(drive_id)

            effective_drive_id = None
            if folder_id:
                # 授权的是某个文件夹时，folder_id 只在其中一个盘上有效，不能默认猜备份盘
                probe_unknown = False
                for drive_id in candidates:
                    probed = self._probe_drive_file(access_token, drive_id, folder_id)
                    if probed is True:
                        effective_drive_id = drive_id
                        break
                    if probed is None:
                        probe_unknown = True
                if not effective_drive_id:
                    if probe_unknown:
                        return None, _public_return(False, "未能确认授权目录所在网盘（网络或登录状态异常），请稍后重试。")
                    return None, _public_return(
                        False,
                        "已授权文件夹，但在备份盘、资源库和默认盘中都找不到该目录，请重新扫码并确认授权目录。"
                    )
            else:
                effective_drive_id = default_drive_id or backup_drive_id or resource_drive_id
                if not effective_drive_id:
                    return None, _public_return(False, "未获取到 drive_id，请稍后重试。")

            token_info["effective_drive_id"] = effective_drive_id
            token_info["drive_verified"] = True
            _save_token(token_info)
            return token_info, None
        except Exception as e:
            return None, _public_return(False, "获取用户 drive 信息异常: {}".format(e))

    # ------------------ 登录相关 ------------------ #
    def get_qr_code(self, get):
        """
        获取扫码登录二维码
        前端从返回的 qr_url / login_id 展示二维码并轮询状态。
        使用文档中的【手机扫码授权模式】接口：
          POST /oauth/authorize/qrcode
          返回 qrCodeUrl / sid
        """
        if requests is None:
            return _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")

        try:
            # 使用中转接口获取二维码
            url = PROXY_URL + "/oauth/authorize/qrcode"
            server_id = _get_server_id()
            payload = {
                "width": 430,
                "height": 430,
                "style": "folder",
                "server_id": server_id
            }
            headers = _proxy_headers(server_id)
            resp = requests.post(url, json=payload, headers=headers, timeout=10, verify=False)
            if resp.status_code != 200:
                return _public_return(False, "获取二维码失败，HTTP 状态码: {}".format(resp.status_code))

            result = resp.json()
            print("中转接口返回的完整数据: {}".format(json.dumps(result, ensure_ascii=False)))
            
            # 检查中转接口返回的状态
            if not result.get("status"):
                return _public_return(False, "获取二维码失败: {}".format(result.get("msg", "未知错误")))
            
            # 从中转接口的 data 中获取二维码信息
            data = result.get("data", {})
            print("解析的 data 内容: {}".format(json.dumps(data, ensure_ascii=False)))
            
            # 尝试多种可能的字段名
            qr_url = (data.get("qrCodeUrl") or data.get("qr_code_url") or 
                     data.get("qr_code") or data.get("url") or 
                     data.get("qrUrl") or "")
            login_id = (data.get("sid") or data.get("login_id") or 
                       data.get("loginId") or "")

            print("解析结果 - qr_url: {}, login_id: {}".format(qr_url, login_id))

            if not qr_url or not login_id:
                return _public_return(False, "返回数据中缺少 qr_url 或 login_id，实际返回: {}".format(json.dumps(result, ensure_ascii=False)), result)

            res_data = {
                "qr_url": qr_url,
                "login_id": login_id,
                "expire": data.get("expire", 300)
            }
            return _public_return(True, "获取二维码成功", res_data)
        except Exception as e:
            return _public_return(False, "请求二维码接口异常: {}".format(e))

    def check_login_status(self, get):
        """
        轮询扫码登录状态
        入参：get.login_id
        登录成功后换取并保存 access_token / refresh_token 等。
        """
        if requests is None:
            return _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")

        login_id = getattr(get, "login_id", None)
        if not login_id:
            return _public_return(False, "缺少 login_id 参数。")

        try:
            # 使用中转接口查询登录状态
            url = PROXY_URL + "/oauth/qrcode/{}/status".format(login_id)
            server_id = _get_server_id()
            headers = _proxy_headers(server_id)
            resp = requests.get(url, headers=headers, timeout=10, verify=False)
            if resp.status_code != 200:
                return _public_return(False, "查询登录状态失败，HTTP 状态码: {}".format(resp.status_code))

            result = resp.json()
            # 检查中转接口返回的状态
            if not result.get("status"):
                return _public_return(False, "查询登录状态失败: {}".format(result.get("msg", "未知错误")))
            
            data = result.get("data", {})
            # 文档状态枚举：WaitLogin / ScanSuccess / LoginSuccess / QRCodeExpired
            status = data.get("status")

            if status == "LoginSuccess":
                # 有新的 authCode 时必须换票。本地已有 token 不能挡住重新扫码（更换授权目录 / 账号）。
                # 没有 authCode 时，才把已保存的 token 当作同一次登录的重复轮询。
                auth_code = data.get("authCode") or data.get("code")
                if not auth_code:
                    existing_token = _load_token()
                    if existing_token and existing_token.get("access_token"):
                        return _public_return(
                            True,
                            "已登录，无需重复换取 token。",
                            {"login_status": status}
                        )
                    return _public_return(False, "登录成功但未拿到 auth_code，请重新扫码。", data)

                # 通过中转接口获取 access_token
                token_url = PROXY_URL + "/oauth/access_token"
                server_id = _get_server_id()
                token_payload = {
                    "code": auth_code,
                    "grant_type": "authorization_code",
                    "server_id": server_id
                }
                headers = _proxy_headers(server_id)
                t_resp = requests.post(token_url, json=token_payload, headers=headers, timeout=10, verify=False)
                if t_resp.status_code != 200:
                    # 把错误码和 message 一并返回，便于排查
                    err_msg = ""
                    try:
                        err_json = t_resp.json()
                        err_code = err_json.get("code")
                        err_message = err_json.get("message")
                        err_msg = "code={}, message={}".format(err_code, err_message)
                    except Exception:
                        try:
                            err_msg = t_resp.text
                        except Exception:
                            err_msg = ""
                    return _public_return(
                        False,
                        "换取 access_token 失败，HTTP 状态码: {}，响应: {}".format(t_resp.status_code, err_msg)
                    )

                token_result = t_resp.json()
                # 检查中转接口返回的状态
                if not token_result.get("status"):
                    return _public_return(False, "换取 access_token 失败: {}".format(token_result.get("msg", "未知错误")))
                
                t_data = token_result.get("data", {})
                if not t_data.get("access_token"):
                    return _public_return(False, "换取 access_token 失败: 返回数据中缺少 access_token")
                save_res = _save_token(t_data, reset_drive=True)
                if not save_res["status"]:
                    return save_res

                # 登录成功后，尝试预取一次 drive 信息，写入 default_drive_id
                _, drive_err = self._ensure_drive_info(t_data)
                if drive_err and not drive_err["status"]:
                    # 获取 drive 失败不阻断登录，只作为附加提示
                    return _public_return(
                        True,
                        "登录成功并保存 token，但获取 drive 信息时出错: {}".format(drive_err.get("msg")),
                        {"login_status": status}
                    )

                return _public_return(True, "登录成功并保存 token。", {"login_status": status})

            return _public_return(True, "查询成功", {"login_status": status, "raw": data})
        except Exception as e:
            return _public_return(False, "查询登录状态异常: {}".format(e))

    # ------------------ 上传相关 ------------------ #
    def test_upload(self, get):
        """
        测试上传一个小文件到阿里云盘。
        """
        if requests is None:
            return _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")

        # 确保 token 可用，必要时自动刷新
        token_info, token_err = _get_valid_token(auto_refresh=True)
        if token_err:
            return token_err

        access_token = token_info.get("access_token")
        if not access_token:
            return _public_return(False, "token 信息中缺少 access_token，请重新扫码登录。")

        test_content = "AliyunDrive Backup Plugin Test - {}".format(time.strftime("%Y-%m-%d %H:%M:%S"))
        file_name = "bt_aliyundrive_test_{}.txt".format(int(time.time()))

        try:
            # 确保有 drive / folder 信息
            token_info, drive_err = self._ensure_drive_info(token_info)
            if drive_err and not drive_err["status"]:
                return drive_err

            headers = {
                "Authorization": "Bearer {}".format(access_token),
                "Content-Type": "application/json;charset=utf-8"
            }

            init_url = BASE_URL + "/adrive/v1.0/openFile/create"
            parent_file_id = getattr(get, "parent_file_id", None)
            if not parent_file_id:
                parent_file_id = token_info.get("folder_id") or "root"
            body = {
                "drive_id": token_info.get("effective_drive_id") or token_info.get("default_drive_id"),
                "parent_file_id": parent_file_id,
                "name": file_name,
                "type": "file",
                "check_name_mode": "auto_rename",
                "size": len(test_content.encode("utf-8"))
            }
            init_resp = requests.post(init_url, headers=headers, json=body, timeout=10)
            if init_resp.status_code != 200:
                # 尝试解析错误信息，便于排查
                err_msg = ""
                try:
                    err_json = init_resp.json()
                    err_code = err_json.get("code")
                    err_message = err_json.get("message")
                    err_msg = "code={}, message={}".format(err_code, err_message)
                except Exception:
                    try:
                        err_msg = init_resp.text
                    except Exception:
                        err_msg = ""
                return _public_return(
                    False,
                    "初始化上传失败，HTTP 状态码: {}，响应: {}".format(init_resp.status_code, err_msg)
                )

            init_data = init_resp.json()
            part_info_list = init_data.get("part_info_list") or []
            upload_url = part_info_list[0].get("upload_url") if part_info_list else None

            if not upload_url:
                return _public_return(False, "初始化返回中未找到 upload_url，请对照文档调整解析字段。", init_data)

            put_resp = requests.put(upload_url, data=test_content.encode("utf-8"), timeout=30)
            if put_resp.status_code not in (200, 201):
                return _public_return(False, "上传文件数据失败，HTTP 状态码: {}".format(put_resp.status_code))

            complete_url = BASE_URL + "/adrive/v1.0/openFile/complete"  # 占位
            complete_body = {
                "drive_id": init_data.get("drive_id"),
                "file_id": init_data.get("file_id"),
                "upload_id": init_data.get("upload_id")
            }
            complete_resp = requests.post(complete_url, headers=headers, json=complete_body, timeout=10)
            if complete_resp.status_code != 200:
                return _public_return(False, "完成上传失败，HTTP 状态码: {}".format(complete_resp.status_code))

            complete_data = complete_resp.json()
            return _public_return(True, "测试上传成功。", {"file_name": file_name, "result": complete_data})
        except Exception as e:
            return _public_return(False, "上传过程异常: {}".format(e))

    # ------------------ 列表相关 ------------------ #
    def list_root_files(self, get):
        """
        获取根目录（root）的文件列表，便于在面板上直接看到当前网盘文件。
        """
        if requests is None:
            return _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")

        # 确保 token 可用，必要时自动刷新
        token_info, token_err = _get_valid_token(auto_refresh=True)
        if token_err:
            return token_err

        access_token = token_info.get("access_token")
        if not access_token:
            return _public_return(False, "token 信息中缺少 access_token，请重新扫码登录。")

        token_info, drive_err = self._ensure_drive_info(token_info)
        if drive_err and not drive_err["status"]:
            return drive_err

        drive_id = token_info.get("effective_drive_id") or token_info.get("default_drive_id")
        if not drive_id:
            return _public_return(False, "未获取到 drive_id，请稍后重试。")

        # 初次调用或未指定时，优先使用授权的 folder_id，其次 root
        parent_file_id = getattr(get, "parent_file_id", None)
        if not parent_file_id or parent_file_id in ("", "root"):
            parent_file_id = token_info.get("folder_id") or "root"

        try:
            headers = {
                "Authorization": "Bearer {}".format(access_token),
                "Content-Type": "application/json;charset=utf-8"
            }
            url = BASE_URL + "/adrive/v1.0/openFile/list"
            body = {
                "drive_id": drive_id,
                "parent_file_id": parent_file_id,
                "limit": 50,
                "order_by": "updated_at",
                "order_direction": "DESC",
                "fields": "*"
            }
            resp = requests.post(url, headers=headers, json=body, timeout=10)
            if resp.status_code != 200:
                try:
                    err_text = resp.text
                except Exception:
                    err_text = ""
                return _public_return(
                    False,
                    "获取文件列表失败，HTTP 状态码: {}，响应: {}".format(resp.status_code, err_text)
                )

            data = resp.json()
            return _public_return(True, "获取文件列表成功。", data)
        except Exception as e:
            return _public_return(False, "获取文件列表异常: {}".format(e))

    # ------------------ 站点备份相关 ------------------ #
    def web(self, get):
        """
        获取站点列表及是否启用备份状态，仿照 alipan 的 web 方法。
        """
        if public is None:
            return _public_return(False, "服务器缺少 public 模块，无法读取站点列表。")

        sites = None
        try:
            sites = public.M('sites').field('id,name,path,ps,project_type').select()
        except Exception:
            sites = None
        if isinstance(sites, str) or not isinstance(sites, list):
            try:
                sites = public.M('sites').field('id,name,edate,path,status,ps').select()
            except Exception as e:
                return _public_return(False, "读取站点列表失败: {}".format(e))
        if isinstance(sites, str) or not isinstance(sites, list):
            return _public_return(False, "读取站点列表失败: {}".format(sites))

        data = []
        for item in sites:
            if not isinstance(item, dict):
                continue
            tmp = dict(item)
            if not tmp.get("project_type"):
                tmp["project_type"] = "PHP"
            # 使用 select() 方法（兼容性更好）
            res_list = self.Db('web').where('sites_id=?', tmp['id']).select()
            if res_list and isinstance(res_list, list) and len(res_list) > 0:
                tmp['backup_status'] = 1
            else:
                tmp['backup_status'] = 0
            data.append(tmp)
        return _public_return(True, "获取站点列表成功。", {"sites": data})

    def sw_web(self, get):
        """
        开启/关闭某个站点的备份。
        参数：sites_id, status(1 开启, 0 关闭)
        """
        if public is None:
            return _public_return(False, "服务器缺少 public 模块，无法操作站点配置。")

        try:
            sites_id = int(get.sites_id)
            status = int(get.status)
        except Exception:
            return _public_return(False, "参数错误：sites_id 或 status 非数字。")

        if status == 1:
            # 开启备份：写入 web 表
            try:
                site = public.M('sites').where('id=?', sites_id).find()
                if not site:
                    return _public_return(False, "站点不存在。")
                date_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
                datas = (sites_id, site['name'], site['path'], date_time)
                self.Db('web').add('sites_id,name,path,create_time', datas)
                return _public_return(True, "已开启站点备份。")
            except Exception as e:
                return _public_return(False, "开启站点备份失败: {}".format(e))
        else:
            # 关闭备份：从 web 表删除
            try:
                self.Db('web').where('sites_id=?', sites_id).delete()
                return _public_return(True, "已关闭站点备份。")
            except Exception as e:
                return _public_return(False, "关闭站点备份失败: {}".format(e))

    # ------------------ 目录备份 ------------------ #
    def _check_backup_dir(self, raw_path):
        if backup_targets is None:
            return False, "缺少 backup_targets 模块。"
        normalize = getattr(backup_targets, "normalize_backup_dir", None)
        if normalize is None:
            return False, "目录备份组件未更新完整，请重新安装插件后再试"
        ok, norm = normalize(raw_path)
        if not ok:
            return False, norm
        if not os.path.isdir(norm):
            return False, "目录不存在：{}".format(norm)
        real = os.path.realpath(norm)
        ok_real, checked = normalize(real)
        if not ok_real:
            return False, checked
        if not os.path.isdir(checked):
            return False, "目录不存在：{}".format(checked)
        return True, checked

    def list_local_dir(self, get):
        """给目录选择器列出子目录。浏览系统目录可以，添加备份时才会拒绝。"""
        raw = getattr(get, "path", None) or "/"
        text = str(raw).strip().replace("\\", "/") or "/"
        if not text.startswith("/") or "\x00" in text or ".." in text.split("/"):
            return _public_return(False, "目录路径无效")
        path = "/" if text == "/" else os.path.realpath(text)
        if not os.path.isdir(path):
            return _public_return(False, "目录不存在：{}".format(path))
        parent = "/" if path == "/" else os.path.dirname(path.rstrip("/")) or "/"
        dirs = []
        try:
            names = sorted(os.listdir(path))
        except Exception as exc:
            return _public_return(False, "无法读取目录：{}".format(exc))
        for name in names:
            if not name or name.startswith("."):
                continue
            full = os.path.join(path, name)
            try:
                if os.path.isdir(full):
                    dirs.append({"name": name, "path": full.replace("\\", "/")})
            except OSError:
                continue
            if len(dirs) >= 400:
                break
        cloud = ""
        normalize = getattr(backup_targets, "normalize_backup_dir", None) if backup_targets else None
        cloud_name = getattr(backup_targets, "backup_dir_cloud_name", None) if backup_targets else None
        if normalize is not None and cloud_name is not None:
            allowed, _norm = normalize(path)
            if allowed:
                cloud = cloud_name(_server_ip(), path)
        return _public_return(True, "ok", {
            "path": path.replace("\\", "/"),
            "parent": parent.replace("\\", "/"),
            "dirs": dirs,
            "cloud_name": cloud,
            "server_ip": _server_ip(),
        })

    def path_bak(self, get):
        """已添加的目录备份。"""
        try:
            rows = self.Db("path").select()
        except Exception as exc:
            return _public_return(False, "读取目录备份失败: {}".format(exc))
        if isinstance(rows, str):
            return _public_return(False, "读取目录备份失败: {}".format(rows))
        if not isinstance(rows, list):
            rows = []
        ip = _server_ip()
        items = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            path = str(row.get("path") or "")
            items.append({
                "id": row.get("id"),
                "path": path,
                "name": row.get("name") or "",
                "cloud_name": backup_targets.backup_dir_cloud_name(ip, path) if backup_targets and hasattr(backup_targets, "backup_dir_cloud_name") else "",
                "create_time": row.get("create_time") or "",
            })
        return _public_return(True, "获取目录备份成功。", {"paths": items, "server_ip": ip})

    def add_path(self, get):
        """添加一个目录，之后的自动备份会打包它。"""
        if backup_targets is None:
            return _public_return(False, "缺少 backup_targets 模块。")
        ok, path = self._check_backup_dir(getattr(get, "path", ""))
        if not ok:
            return _public_return(False, path)
        name = path.rstrip("/").split("/")[-1] or "dir"
        try:
            existing = self.Db("path").where("path=?", path).select()
        except Exception as exc:
            return _public_return(False, "读取目录备份失败: {}".format(exc))
        if isinstance(existing, list) and existing:
            return _public_return(False, "这个目录已经在备份列表里")
        date_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
        added = self.Db("path").add("path,name,create_time", (path, name, date_time))
        if isinstance(added, str) and added.startswith("error"):
            return _public_return(False, "添加目录备份失败: {}".format(added))
        cloud = backup_targets.backup_dir_cloud_name(_server_ip(), path)
        return _public_return(True, "已添加目录备份，云盘目录为 {}".format(cloud), {"path": path, "cloud_name": cloud})

    def del_path(self, get):
        """从备份列表移除目录，不删除云盘上已有的文件。"""
        if backup_targets is None:
            return _public_return(False, "缺少 backup_targets 模块。")
        ok, path = backup_targets.normalize_backup_dir(getattr(get, "path", ""))
        if not ok:
            path = str(getattr(get, "path", "") or "").strip()
        if not path:
            return _public_return(False, "缺少目录路径")
        deleted = self.Db("path").where("path=?", path).delete()
        if isinstance(deleted, str) and deleted.startswith("error"):
            return _public_return(False, "移除目录备份失败: {}".format(deleted))
        return _public_return(True, "已移除目录备份")

    # ------------------ 数据库备份相关 ------------------ #
    def db_bak(self, get):
        """
        获取数据库列表及是否启用备份状态，仿照 alipan 的 db_bak 方法。
        """
        if public is None:
            return _public_return(False, "服务器缺少 public 模块，无法读取数据库列表。")

        # 确保 database 表存在
        self._ensure_database_table()

        try:
            databases = public.M('databases').field('*').select()
        except Exception as e:
            return _public_return(False, "读取数据库列表失败: {}".format(e))

        # 确保 conf 表存在
        self._ensure_conf_table()
        
        # 获取 MySQL 配置
        port_list = self.Db('conf').where('key=?', 'port').select()
        mysql_root_list = self.Db('conf').where('key=?', 'mysql_root').select()
        
        port_val = '3306'
        if port_list and isinstance(port_list, list) and len(port_list) > 0:
            port_item = port_list[0]
            if isinstance(port_item, dict):
                port_val = port_item.get('val', '3306')
            elif isinstance(port_item, (list, tuple)) and len(port_item) > 1:
                port_val = port_item[1]  # 假设第二列是 val
        
        mysql_root_val = ''
        if mysql_root_list and isinstance(mysql_root_list, list) and len(mysql_root_list) > 0:
            mysql_root_item = mysql_root_list[0]
            if isinstance(mysql_root_item, dict):
                mysql_root_val = mysql_root_item.get('val', '')
            elif isinstance(mysql_root_item, (list, tuple)) and len(mysql_root_item) > 1:
                mysql_root_val = mysql_root_item[1]  # 假设第二列是 val

        data = []
        for item in databases:
            tmp = dict(item)
            try:
                # 使用 select() 方法获取所有匹配的记录，然后检查（兼容性更好）
                db_id = tmp.get('id')
                if not db_id:
                    tmp['backup_status'] = 0
                    data.append(tmp)
                    continue
                
                res_list = self.Db('database').where('databases_id=?', db_id).select()
                # get() 返回列表，检查是否有匹配的记录
                found = False
                if res_list and isinstance(res_list, list):
                    for res_item in res_list:
                        if isinstance(res_item, dict):
                            # 字典格式，检查 databases_id 字段
                            if res_item.get('databases_id') == db_id:
                                found = True
                                break
                        elif isinstance(res_item, (list, tuple)) and len(res_item) > 0:
                            # 列表/元组格式，假设第一列是 databases_id
                            if res_item[0] == db_id:
                                found = True
                                break
                
                tmp['backup_status'] = 1 if found else 0
            except Exception as e:
                # 查询出错，默认未开启
                import traceback
                print("检查数据库备份状态时出错 (db_id={}): {} - {}".format(tmp.get('id'), e, traceback.format_exc()))
                tmp['backup_status'] = 0
            data.append(tmp)
        
        return _public_return(True, "获取数据库列表成功。", {
            "database": data,
            "port": port_val,
            "mysql_root": mysql_root_val
        })

    def _ensure_database_table(self):
        """确保 database 表存在（兼容旧版本 mydb.py）"""
        try:
            import sqlite3
            db_file = _db_file()
            if os.path.exists(db_file):
                conn = sqlite3.connect(db_file)
                c = conn.cursor()
                # 检查表是否存在
                c.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='database'")
                if not c.fetchone():
                    # 表不存在，创建它
                    c.execute("""
                        CREATE TABLE IF NOT EXISTS database (
                            databases_id INTEGER PRIMARY KEY,
                            name TEXT,
                            ps TEXT,
                            create_time TEXT
                        );
                    """)
                    conn.commit()
                conn.close()
        except Exception as e:
            print("确保 database 表存在时出错: {}".format(e))

    def sw_db(self, get):
        """
        开启/关闭某个数据库的备份。
        参数：databases_id, status(1 开启, 0 关闭)
        """
        if public is None:
            return _public_return(False, "服务器缺少 public 模块，无法操作数据库配置。")

        # 确保 database 表存在
        self._ensure_database_table()

        try:
            databases_id = int(get.databases_id)
            status = int(get.status)
        except Exception:
            return _public_return(False, "参数错误：databases_id 或 status 非数字。")

        if status == 1:
            # 开启备份：写入 database 表
            try:
                db_one = public.M('databases').where('id=?', databases_id).find()
                if not db_one:
                    return _public_return(False, "数据库不存在。")
                date_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
                existing_list = self.Db('database').where('databases_id=?', databases_id).select()
                if existing_list and isinstance(existing_list, list) and len(existing_list) > 0:
                    # 已存在记录，先删除
                    self.Db('database').where('databases_id=?', databases_id).delete()
                # 添加新记录
                datas = (databases_id, db_one['name'], db_one.get('ps', ''), date_time)
                add_result = self.Db('database').add('databases_id,name,ps,create_time', datas)
                if isinstance(add_result, str) and add_result.startswith('error'):
                    return _public_return(False, "开启数据库备份失败: {}".format(add_result))
                return _public_return(True, "已开启数据库备份。")
            except Exception as e:
                import traceback
                return _public_return(False, "开启数据库备份失败: {} - {}".format(e, traceback.format_exc()))
        else:
            # 关闭备份：从 database 表删除
            try:
                deleted = self.Db('database').where('databases_id=?', databases_id).delete()
                if isinstance(deleted, str) and deleted.startswith('error'):
                    return _public_return(False, "关闭数据库备份失败: {}".format(deleted))
                # deleted 可能是 0（记录不存在）或大于 0（成功删除），都算成功
                return _public_return(True, "已关闭数据库备份。")
            except Exception as e:
                import traceback
                return _public_return(False, "关闭数据库备份失败: {} - {}".format(e, traceback.format_exc()))

    def _ensure_conf_table(self):
        """确保 conf 表存在（兼容旧版本 mydb.py）"""
        try:
            import sqlite3
            db_file = _db_file()
            if os.path.exists(db_file):
                conn = sqlite3.connect(db_file)
                c = conn.cursor()
                # 检查表是否存在
                c.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='conf'")
                if not c.fetchone():
                    # 表不存在，创建它
                    c.execute("""
                        CREATE TABLE IF NOT EXISTS conf (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            key TEXT UNIQUE,
                            val TEXT
                        );
                    """)
                    conn.commit()
                conn.close()
        except Exception as e:
            print("确保 conf 表存在时出错: {}".format(e))

    def db_info(self, get):
        """
        保存 MySQL 配置信息（端口和 root 密码）
        参数：port, mysql_root
        """
        # 确保 conf 表存在
        self._ensure_conf_table()

        try:
            port = get.port if hasattr(get, 'port') else '3306'
            mysql_root = get.mysql_root if hasattr(get, 'mysql_root') else ''
            
            # 保存端口
            port_existing = self.Db('conf').where('key=?', 'port').select()
            if port_existing and isinstance(port_existing, list) and len(port_existing) > 0:
                # 更新：先删除旧记录
                self.Db('conf').where('key=?', 'port').delete()
            self.Db('conf').add('key,val', ('port', port))
            
            # 保存 root 密码
            mysql_root_existing = self.Db('conf').where('key=?', 'mysql_root').select()
            if mysql_root_existing and isinstance(mysql_root_existing, list) and len(mysql_root_existing) > 0:
                # 更新：先删除旧记录
                self.Db('conf').where('key=?', 'mysql_root').delete()
            self.Db('conf').add('key,val', ('mysql_root', mysql_root))
            
            return _public_return(True, "数据库配置已保存。")
        except Exception as e:
            import traceback
            return _public_return(False, "保存数据库配置失败: {} - {}".format(e, traceback.format_exc()))

    # ------------------ Docker 备份 ------------------ #
    def docker_bak(self, get):
        """列出本机容器和 Compose 项目，并标出是否已加入备份。"""
        if backup_targets is None:
            return _public_return(False, "缺少 backup_targets 模块。")
        targets, err = backup_targets.discover_docker()
        enabled = {}
        try:
            rows = self.Db("docker").select()
        except Exception:
            rows = []
        if isinstance(rows, list):
            for row in rows:
                if isinstance(row, dict) and row.get("target_id"):
                    enabled[row.get("target_id")] = row
        current_ids = set(item.get("target_id") for item in targets if isinstance(item, dict))
        by_name = {}
        for item in targets:
            if isinstance(item, dict) and item.get("kind") == "container" and item.get("name"):
                by_name[item.get("name")] = item
        if isinstance(rows, list):
            for row in rows:
                if not isinstance(row, dict) or row.get("kind") != "container":
                    continue
                old_id = row.get("target_id")
                if not old_id or old_id in current_ids:
                    continue
                current = by_name.get(row.get("name"))
                if not current:
                    continue
                self._retarget_container(old_id, current.get("target_id"), row.get("name") or current.get("name"), row.get("path") or "")
                enabled.pop(old_id, None)
                enabled[current.get("target_id")] = row
        for item in targets:
            item["backup_status"] = 1 if item.get("target_id") in enabled else 0
        return _public_return(True, err or "获取 Docker 列表成功。", {"targets": targets, "hint": err})

    def _retarget_container(self, old_id, new_id, name, path=""):
        """容器重建后，把备份记录改到新的容器编号。"""
        old_id = str(old_id or "").strip()
        new_id = str(new_id or "").strip()
        if not old_id or not new_id or old_id == new_id:
            return
        try:
            self.Db("docker").where("target_id=?", old_id).delete()
            exists = self.Db("docker").where("target_id=?", new_id).find()
            if exists:
                return
            date_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
            self.Db("docker").add(
                "target_id,name,kind,path,create_time",
                (new_id, name or new_id.split(":", 1)[-1], "container", path or "", date_time),
            )
        except Exception as exc:
            print("更新容器备份编号失败: {}".format(exc))

    def sw_docker(self, get):
        """开启或关闭一个容器 / Compose 项目的备份。"""
        try:
            status = int(get.status)
        except Exception:
            return _public_return(False, "参数错误：status 非数字。")
        target_id = str(getattr(get, "target_id", "") or "").strip()
        # 不能用 name：面板会把请求里的 name 当成插件名，项目名一传过去就变成「插件不存在」。
        name = str(getattr(get, "target_name", "") or "").strip()
        kind = str(getattr(get, "kind", "") or "").strip()
        path = str(getattr(get, "path", "") or "").strip()
        if kind not in ("container", "compose", "volume") or not target_id or "\n" in target_id or "\x00" in target_id:
            return _public_return(False, "参数错误：Docker 备份目标无效。")
        if not name:
            name = target_id.split(":", 1)[-1]
        try:
            self.Db("docker").where("target_id=?", target_id).delete()
            if status == 1:
                date_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
                added = self.Db("docker").add("target_id,name,kind,path,create_time", (target_id, name, kind, path, date_time))
                if isinstance(added, str) and added.startswith("error"):
                    return _public_return(False, "开启 Docker 备份失败: {}".format(added))
                return _public_return(True, "已开启 Docker 备份。")
            return _public_return(True, "已关闭 Docker 备份。")
        except Exception as e:
            return _public_return(False, "操作 Docker 备份失败: {}".format(e))

    def sw_docker_batch(self, get):
        """一次勾选或取消当前列表里的全部 Docker 目标。"""
        try:
            status = int(get.status)
        except Exception:
            return _public_return(False, "参数错误：status 非数字。")
        if status not in (0, 1):
            return _public_return(False, "参数错误：status 只能是 0 或 1。")
        raw = getattr(get, "items", "") or "[]"
        if not isinstance(raw, str):
            raw = str(raw)
        try:
            items = json.loads(raw)
        except Exception:
            return _public_return(False, "Docker 列表格式不正确")
        if not isinstance(items, list):
            return _public_return(False, "Docker 列表格式不正确")
        done = 0
        failed = 0
        for item in items:
            if not isinstance(item, dict):
                failed += 1
                continue
            target_id = str(item.get("target_id") or "").strip()
            name = str(item.get("target_name") or "").strip()
            kind = str(item.get("kind") or "").strip()
            path = str(item.get("path") or "").strip()
            if kind not in ("container", "compose", "volume") or not target_id or "\n" in target_id or "\x00" in target_id:
                failed += 1
                continue
            if not name:
                name = target_id.split(":", 1)[-1]
            try:
                self.Db("docker").where("target_id=?", target_id).delete()
                if status == 1:
                    date_time = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
                    added = self.Db("docker").add(
                        "target_id,name,kind,path,create_time",
                        (target_id, name, kind, path, date_time),
                    )
                    if isinstance(added, str) and added.startswith("error"):
                        failed += 1
                        continue
                done += 1
            except Exception:
                failed += 1
        if done == 0:
            return _public_return(False, "没有勾选成功" if status == 1 else "没有取消成功")
        action = "已开启" if status == 1 else "已关闭"
        msg = "{} {} 个 Docker 备份".format(action, done)
        if failed:
            msg += "，{} 个失败".format(failed)
        return _public_return(True, msg, {"done": done, "failed": failed})

    # ------------------ 面板备份通道 ------------------ #
    def upload_file(self, get=None, data_type=None):
        """
        面板计划任务备份网站、数据库、目录、Docker 后调用。
        只负责把已经打好的本地文件传到阿里云盘，不删除本地文件。
        """
        if backup_targets is None:
            return _public_return(False, "缺少 backup_targets 模块。")
        filename, folder = backup_targets.parse_panel_upload_args(get, data_type)
        if not filename or not os.path.isfile(filename):
            return _public_return(False, "上传文件不存在: {}".format(filename or ""))
        parent_id, err = self._panel_backup_folder(folder)
        if not parent_id:
            return _public_return(False, err or "无法准备云盘目录")
        success, msg, result = self.upload_file_to_drive(
            filename,
            parent_file_id=parent_id,
            file_name=os.path.basename(filename),
        )
        if success:
            return _public_return(True, "上传成功", result)
        return _public_return(False, msg or "上传失败")

    def delete_file(self, filename=None, data_type=None):
        """按文件名删除面板备份通道里的云端文件。"""
        if backup_targets is None:
            return _public_return(False, "缺少 backup_targets 模块。")
        name, folder = backup_targets.parse_panel_upload_args(filename, data_type)
        base_name = os.path.basename(str(name or "").replace("\\", "/"))
        if not base_name:
            return _public_return(False, "缺少要删除的文件名。")
        parent_id, err = self._panel_backup_folder(folder, create=False)
        if not parent_id:
            return _public_return(False, err or "云盘目录不存在")
        ok, msg, items = self.list_drive_items(parent_id, file_type="file")
        if not ok:
            return _public_return(False, msg or "列出云端文件失败")
        deleted = 0
        for item in items or []:
            if item.get("name") == base_name and item.get("file_id"):
                success, del_msg = self.delete_file_in_drive(item.get("file_id"))
                if not success:
                    return _public_return(False, del_msg or "删除失败")
                deleted += 1
        if deleted:
            return _public_return(True, "已删除 {} 个文件".format(deleted))
        return _public_return(False, "云端没有找到文件 {}".format(base_name))

    def get_list(self, path=None):
        """给面板备份文件列表用的目录列举。path 形如 /docker 或 docker。"""
        folder = "site"
        if isinstance(path, str) and path.strip("/"):
            folder = backup_targets.panel_backup_folder(path.strip("/").split("/")[0]) if backup_targets else "other"
        elif path is not None and not isinstance(path, str):
            raw = getattr(path, "path", None) or getattr(path, "folder", None) or ""
            if raw and backup_targets:
                folder = backup_targets.panel_backup_folder(str(raw).strip("/").split("/")[0])
        parent_id, err = self._panel_backup_folder(folder, create=False)
        if not parent_id:
            return {"path": "/" + folder, "list": [], "msg": err or ""}
        ok, msg, items = self.list_drive_items(parent_id, file_type="file")
        rows = []
        if ok:
            for item in items or []:
                rows.append({
                    "name": item.get("name"),
                    "type": "F",
                    "size": item.get("size"),
                    "time": item.get("updated_at") or item.get("created_at"),
                    "download": item.get("file_id"),
                })
        return {"path": "/" + folder, "list": rows, "msg": "" if ok else msg}

    def _panel_backup_folder(self, folder, create=True):
        """BTBackup/panel/<类型> 的 file_id。create=False 时目录不存在就返回空。"""
        token_info, token_err = _get_valid_token(auto_refresh=True)
        if token_err or not token_info:
            return None, token_err.get("msg") if token_err else "尚未登录"
        token_info, drive_err = self._ensure_drive_info(token_info)
        if not token_info or (drive_err and not drive_err.get("status")):
            return None, drive_err.get("msg") if drive_err else "获取 drive 信息失败"
        parent = token_info.get("folder_id") or "root"
        drive_id = token_info.get("effective_drive_id") or token_info.get("default_drive_id")
        root_name = "BTBackup"
        try:
            custom = self._get_config_value("backup_folder", "BTBackup")
            if custom:
                root_name = custom
        except Exception:
            pass
        root_id, err = self.ensure_drive_folder(parent, root_name, drive_id=drive_id)
        if not root_id:
            return None, err
        panel_id, err = self.ensure_drive_folder(root_id, "panel", drive_id=drive_id)
        if not panel_id:
            return None, err
        if not create:
            ok, _msg, items = self.list_drive_items(panel_id, drive_id=drive_id, file_type="folder")
            if not ok:
                return None, _msg
            for item in items or []:
                if item.get("name") == folder and item.get("file_id"):
                    return item.get("file_id"), ""
            return None, "目录不存在"
        return self.ensure_drive_folder(panel_id, folder, drive_id=drive_id)

    # ------------------ 偏好设置相关 ------------------ #
    def my_config(self, get):
        """
        获取偏好设置
        """
        # 确保 conf 表存在
        self._ensure_conf_table()
        
        try:
            # 获取各项配置
            site_keep = self._get_config_value('site_keep', '10')
            db_keep = self._get_config_value('db_keep', '10')
            docker_keep = self._get_config_value('docker_keep', '10')
            ext_map = self._get_config_value('ext_map', '')
            exclude_dirs = self._get_config_value('exclude_dirs', '')
            webhook_enabled = self._get_config_value('webhook_enabled', '0')
            webhook_type = self._get_config_value('webhook_type', 'wecom')
            webhook_url = self._get_config_value('webhook_url', '')
            webhook_on_success = self._get_config_value('webhook_on_success', '1')
            webhook_on_failure = self._get_config_value('webhook_on_failure', '1')
            webhook_on_exception = self._get_config_value('webhook_on_exception', '1')
            webhook_on_summary = self._get_config_value('webhook_on_summary', '1')
            webhook_mention_all = self._get_config_value('webhook_mention_all', '0')
            
            # 打印调试信息（地址里带 key，不打印）
            print("读取配置 - site_keep: {}, db_keep: {}, webhook_enabled: {}, webhook_type: {}".format(
                site_keep, db_keep, webhook_enabled, webhook_type
            ))
            
            if site_keep is None or site_keep == '' or site_keep == 'None':
                site_keep = '10'
            else:
                try:
                    int(site_keep)  # 验证是否为数字，包括 0
                    # 如果是有效数字，保留原值（包括 '0'）
                except (ValueError, TypeError):
                    site_keep = '10'
            
            if db_keep is None or db_keep == '' or db_keep == 'None':
                db_keep = '10'
            else:
                try:
                    int(db_keep)
                except (ValueError, TypeError):
                    db_keep = '10'
            if docker_keep is None or docker_keep == '' or docker_keep == 'None':
                docker_keep = '10'
            else:
                try:
                    int(docker_keep)
                except (ValueError, TypeError):
                    docker_keep = '10'
            
            # 确保文本字段不为 None
            if ext_map is None or ext_map == 'None':
                ext_map = ''
            if exclude_dirs is None or str(exclude_dirs).strip() in ("", "None"):
                exclude_dirs = default_exclude_dirs_text()
            
            if webhook_type not in ("wecom", "generic"):
                webhook_type = "wecom"
            return _public_return(True, "获取配置成功", {
                "site_keep": str(site_keep),
                "db_keep": str(db_keep),
                "docker_keep": str(docker_keep),
                "ext_map": str(ext_map) if ext_map else '',
                "exclude_dirs": str(exclude_dirs) if exclude_dirs else '',
                "webhook_enabled": "1" if _flag_on(webhook_enabled, False) else "0",
                "webhook_type": webhook_type,
                "webhook_url": str(webhook_url or ""),
                "webhook_on_success": "1" if _flag_on(webhook_on_success, True) else "0",
                "webhook_on_failure": "1" if _flag_on(webhook_on_failure, True) else "0",
                "webhook_on_exception": "1" if _flag_on(webhook_on_exception, True) else "0",
                "webhook_on_summary": "1" if _flag_on(webhook_on_summary, True) else "0",
                "webhook_mention_all": "1" if _flag_on(webhook_mention_all, False) else "0",
            })
        except Exception as e:
            import traceback
            return _public_return(False, "获取配置失败: {} - {}".format(e, traceback.format_exc()))

    def save_config(self, get):
        """
        保存偏好设置
        """
        # 确保 conf 表存在
        self._ensure_conf_table()
        
        try:
            # 获取参数
            site_keep = get.site_keep if hasattr(get, 'site_keep') else None
            db_keep = get.db_keep if hasattr(get, 'db_keep') else None
            docker_keep = get.docker_keep if hasattr(get, 'docker_keep') else None
            ext_map = get.ext_map if hasattr(get, 'ext_map') else ''
            exclude_dirs = get.exclude_dirs if hasattr(get, 'exclude_dirs') else ''
            webhook_settings, webhook_err = _webhook_settings_from_get(get)
            if webhook_err:
                return _public_return(False, webhook_err)
            
            # 转换为字符串，避免类型问题
            # 注意：'0' 是有效值（表示不限制），不应该被替换
            if site_keep is None:
                site_keep = '10'
            else:
                site_keep = str(site_keep).strip()
                if site_keep == '' or site_keep == 'None':
                    site_keep = '10'
            
            if db_keep is None:
                db_keep = '10'
            else:
                db_keep = str(db_keep).strip()
                if db_keep == '' or db_keep == 'None':
                    db_keep = '10'
            if docker_keep is None:
                docker_keep = '10'
            else:
                docker_keep = str(docker_keep).strip()
                if docker_keep == '' or docker_keep == 'None':
                    docker_keep = '10'
            
            # 验证参数
            try:
                site_keep_int = int(site_keep)
                db_keep_int = int(db_keep)
                docker_keep_int = int(docker_keep)
                
                if site_keep_int < 0 or site_keep_int > 999:
                    return _public_return(False, "站点备份保留数量必须在 0-999 之间")
                if db_keep_int < 0 or db_keep_int > 999:
                    return _public_return(False, "数据库备份保留数量必须在 0-999 之间")
                if docker_keep_int < 0 or docker_keep_int > 999:
                    return _public_return(False, "Docker 备份保留数量必须在 0-999 之间")
            except ValueError:
                return _public_return(False, "参数格式错误，数字字段必须为整数")
            
            # 保存配置
            configs = {
                'site_keep': str(site_keep),
                'db_keep': str(db_keep),
                'docker_keep': str(docker_keep),
                'ext_map': str(ext_map) if ext_map else '',
                'exclude_dirs': str(exclude_dirs) if exclude_dirs else ''
            }
            configs.update(webhook_settings)
            
            print("保存配置 - site_keep: {}, db_keep: {}, webhook_enabled: {}, webhook_type: {}".format(
                configs['site_keep'], configs['db_keep'], configs['webhook_enabled'], configs['webhook_type']
            ))
            
            saved_count = 0
            # 使用 SQLite 的 INSERT OR REPLACE 语句，更可靠
            try:
                import sqlite3
                db_file = _db_file()
                conn = sqlite3.connect(db_file)
                c = conn.cursor()
                
                for key, val in configs.items():
                    try:
                        # 使用 INSERT OR REPLACE 确保唯一性（conf 表的 key 字段是 UNIQUE）
                        c.execute("INSERT OR REPLACE INTO conf (key, val) VALUES (?, ?)", (key, val))
                        saved_count += 1
                        shown = val if key != "webhook_url" else "(已隐藏)"
                        print("保存配置项 {} = {}".format(key, shown))
                    except Exception as e:
                        print("保存配置 {} 时出错: {}".format(key, e))
                        import traceback
                        traceback.print_exc()
                
                conn.commit()
                conn.close()
                print("配置保存完成，共保存 {} 项".format(saved_count))
            except Exception as e:
                print("保存配置时数据库操作出错: {}".format(e))
                import traceback
                traceback.print_exc()
            
            if saved_count == len(configs):
                return _public_return(True, "配置保存成功（{} 项）".format(saved_count))
            else:
                return _public_return(False, "配置部分保存成功（{}/{} 项）".format(saved_count, len(configs)))
        except Exception as e:
            import traceback
            return _public_return(False, "保存配置失败: {} - {}".format(e, traceback.format_exc()))

    def test_webhook(self, get):
        """按页面上当前填写的地址发一条测试通知，不要求先保存，也不 @所有人。"""
        if requests is None:
            return _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")
        kind = getattr(get, "webhook_type", None) or "wecom"
        kind = str(kind).strip()
        if kind not in ("wecom", "generic"):
            return _public_return(False, "不支持的 Webhook 类型")
        ok, url_or_err = validate_webhook_url(getattr(get, "webhook_url", ""))
        if not ok:
            return _public_return(False, url_or_err)
        notifier = WebhookNotifier({
            "enabled": True,
            "type": kind,
            "url": url_or_err,
            "on_success": True,
            "on_failure": True,
            "on_exception": True,
            "on_summary": True,
            "mention_all": False,
        })
        sent, msg = notifier._send(
            "success",
            "webhook_test",
            "Webhook 测试",
            "这是一条测试通知。收到后说明地址可用；正式备份会按勾选的事件发送。",
            target="测试",
            target_type="job",
            mention=False,
        )
        if sent:
            return _public_return(True, "测试通知已发送，请到接收端确认。")
        return _public_return(False, "测试通知发送失败：{}".format(msg))

    def _get_config_value(self, key, default=''):
        """
        获取配置值
        """
        try:
            # 确保 conf 表存在
            self._ensure_conf_table()
            quiet = key in ("mysql_root", "webhook_url")
            res_list = self.Db('conf').where('key=?', key).select()
            if not quiet:
                print("获取配置值 {} - 查询结果: {}".format(key, res_list))
            
            if res_list and isinstance(res_list, list) and len(res_list) > 0:
                item = res_list[0]
                if not quiet:
                    print("获取配置值 {} - 第一条记录: {}".format(key, item))
                
                if isinstance(item, dict):
                    val = item.get('val', default)
                    if not quiet:
                        print("获取配置值 {} - 从字典获取 val: {}".format(key, val))
                    # 如果值是 None，返回默认值
                    if val is None:
                        return default
                    # 直接返回字符串形式，包括空字符串和 '0'
                    return str(val)
                elif isinstance(item, (list, tuple)):
                    if len(item) > 2:
                        val = item[2]  # 第三列是 val
                    elif len(item) > 1:
                        val = item[1]  # 如果只有两列，第二列是 val
                    else:
                        return default
                    if not quiet:
                        print("获取配置值 {} - 从列表获取 val: {}".format(key, val))
                    if val is None:
                        return default
                    return str(val)
            if not quiet:
                print("获取配置值 {} - 未找到记录，返回默认值: {}".format(key, default))
            return default
        except Exception as e:
            print("获取配置值 {} 时出错: {}".format(key, e))
            import traceback
            traceback.print_exc()
            return default

    # ------------------ 计划任务相关 ------------------ #
    cron_title = u"[阿里云盘免费备份插件]守护任务(勿删)"

    def crontab(self, get):
        """
        检查计划任务状态
        """
        if public is None:
            return _public_return(False, "服务器缺少 public 模块，无法检查计划任务。")
        try:
            cron = public.M('crontab').where('name=?', self.cron_title).find()
            is_cron = 1 if cron else 0
            hour, minute = _backup_clock()
            if cron:
                self._apply_backup_clock(cron, hour, minute)
            return _public_return(True, "查询成功", {
                "is_cron": is_cron,
                "cron_title": self.cron_title,
                "hour": hour,
                "minute": minute,
                "schedule": "{:02d}:{:02d}".format(hour, minute),
            })
        except Exception as e:
            return _public_return(False, "检查计划任务失败: {}".format(e))

    def add_sync_task(self, get):
        """
        创建自动备份计划任务（每天 02:30 执行 service.py）
        """
        if public is None:
            return _public_return(False, "服务器缺少 public 模块，无法创建计划任务。")
        try:
            import crontab
            hour, minute = _backup_clock()
            res = public.M('crontab').where('name=?', self.cron_title).find()
            if res:
                self._apply_backup_clock(res, hour, minute)
                return _public_return(True, "自动备份已在每天 {:02d}:{:02d} 执行".format(hour, minute), {
                    "hour": hour,
                    "minute": minute,
                    "schedule": "{:02d}:{:02d}".format(hour, minute),
                })
            data = {
                'name': self.cron_title,
                'type': 'day',
                'where1': '',
                'sBody': 'btpython /www/server/panel/plugin/aliyundrive_backup/service.py',
                'backupTo': 'localhost',
                'sType': 'toShell',
                'hour': hour,
                'minute': minute,
                'week': '',
                'sName': '',
                'urladdress': '',
                'save': ''
            }
            crontab.crontab().AddCrontab(data)
            if hasattr(public, 'WriteLog'):
                public.WriteLog('[阿里云盘备份]插件', '新增定时守护任务')
            
            # 同时创建 token 刷新任务（每小时执行一次）
            self._ensure_token_refresh_task()
            
            return _public_return(True, "已设置每天 {:02d}:{:02d} 自动备份".format(hour, minute), {
                "hour": hour,
                "minute": minute,
                "schedule": "{:02d}:{:02d}".format(hour, minute),
            })
        except Exception as e:
            return _public_return(False, "创建计划任务失败: {}".format(e))

    def _apply_backup_clock(self, cron, hour, minute):
        """把仍停在旧的 02:30 的任务改到这台机器自己的分钟。"""
        if not isinstance(cron, dict) or public is None:
            return
        try:
            current_hour = int(cron.get("hour") if cron.get("hour") not in (None, "") else -1)
            current_minute = int(cron.get("minute") if cron.get("minute") not in (None, "") else -1)
        except (TypeError, ValueError):
            return
        if not (current_hour == 2 and current_minute == 30 and minute != 30):
            return
        cron_id = cron.get("id")
        if not cron_id:
            return
        try:
            public.M("crontab").where("id=?", cron_id).setField("hour", hour)
            public.M("crontab").where("id=?", cron_id).setField("minute", minute)
            import crontab
            crontab.crontab().sync_to_crond(cron_id)
        except Exception as exc:
            print("调整备份时间失败: {}".format(exc))

    def backup_now(self, get):
        """把一个站点或一个目录放进面板任务队列，马上备份。"""
        if public is None:
            return _public_return(False, "服务器缺少 public 模块，无法创建任务。")
        kind = str(getattr(get, "kind", "") or "").strip()
        service = os.path.join(plugin_path.rstrip("/"), "service.py")
        if not os.path.isfile(service):
            return _public_return(False, "找不到备份脚本")
        if kind == "site":
            try:
                sites_id = int(getattr(get, "sites_id", 0) or 0)
            except (TypeError, ValueError):
                return _public_return(False, "站点参数错误")
            if sites_id <= 0:
                return _public_return(False, "站点参数错误")
            try:
                site = public.M("sites").where("id=?", sites_id).find()
            except Exception as exc:
                return _public_return(False, "读取站点失败: {}".format(exc))
            if not site:
                return _public_return(False, "站点不存在")
            site_name = site.get("name") if isinstance(site, dict) else str(sites_id)
            shell = "btpython {} --only site --id {}".format(service, sites_id)
            title = "立即备份站点 {}".format(site_name)
        elif kind == "path":
            ok, path = self._check_backup_dir(getattr(get, "path", ""))
            if not ok:
                return _public_return(False, path)
            import base64
            encoded = base64.b64encode(path.encode("utf-8")).decode("ascii")
            shell = "btpython {} --only path --path-b64 {}".format(service, encoded)
            title = "立即备份目录 {}".format(path)
        else:
            return _public_return(False, "只能立即备份站点或目录")
        try:
            import panelTask
            panelTask.bt_task().create_task(title, 0, shell)
        except Exception as exc:
            return _public_return(False, "创建备份任务失败: {}".format(exc))
        return _public_return(True, "已开始备份，完成后会发通知")
    
    def _ensure_token_refresh_task(self):
        """
        确保 token 刷新计划任务存在（每小时执行一次）
        直接调用 Python 脚本，避免依赖面板端口
        """
        if public is None:
            return
        try:
            import crontab
            refresh_cron_title = "阿里云盘备份-Token刷新"
            res = public.M('crontab').where('name=?', refresh_cron_title).find()
            if res:
                return  # 已存在，无需重复创建
            
            # 创建每小时执行一次的任务（直接调用 Python 方法）
            # 使用 btpython 执行一个简单的 Python 脚本来刷新 token
            refresh_script = '''#!/usr/bin/env python
# -*- coding: utf-8 -*-
import sys
import os
sys.path.insert(0, "/www/server/panel")
sys.path.insert(0, "/www/server/panel/plugin/aliyundrive_backup")
try:
    from aliyundrive_backup_main import _get_valid_token
    token_info, token_err = _get_valid_token(auto_refresh=True)
    if token_err:
        print("Token刷新失败: {}".format(token_err.get("msg", "未知错误")))
    else:
        print("Token刷新成功")
except Exception as e:
    print("Token刷新异常: {}".format(e))
'''
            refresh_script_path = os.path.join(plugin_path, "refresh_token.py")
            try:
                with open(refresh_script_path, "w", encoding="utf-8") as f:
                    f.write(refresh_script)
                os.chmod(refresh_script_path, 0o755)
            except Exception as e:
                if hasattr(public, 'WriteLog'):
                    public.WriteLog('[阿里云盘备份]插件', '创建Token刷新脚本失败: {}'.format(e))
                return
            
            # 创建每小时执行一次的任务
            data = {
                'name': refresh_cron_title,
                'type': 'hour',
                'where1': '',
                'sBody': 'btpython {} > /dev/null 2>&1'.format(refresh_script_path),
                'backupTo': 'localhost',
                'sType': 'toShell',
                'hour': '',
                'minute': '0',
                'week': '',
                'sName': '',
                'urladdress': '',
                'save': ''
            }
            crontab.crontab().AddCrontab(data)
            if hasattr(public, 'WriteLog'):
                public.WriteLog('[阿里云盘备份]插件', '新增Token刷新任务（每小时）')
        except Exception as e:
            # 失败不影响主流程，只记录日志
            if hasattr(public, 'WriteLog'):
                public.WriteLog('[阿里云盘备份]插件', '创建Token刷新任务失败: {}'.format(e))

    def stop_sync_task(self, get):
        """
        停止自动备份计划任务
        """
        if public is None:
            return _public_return(False, "服务器缺少 public 模块，无法删除计划任务。")
        try:
            import crontab
            id = public.M('crontab').where('name=?', self.cron_title).getField('id')
            if id:
                crontab.crontab().DelCrontab({'id': id})
            return _public_return(True, "操作成功!")
        except Exception as e:
            return _public_return(False, "删除计划任务失败: {}".format(e))

    def start_task(self, get):
        """
        手动执行一次备份队列
        """
        if public is None:
            return _public_return(False, "服务器缺少 public 模块，无法创建任务。")
        try:
            import panelTask
            t = panelTask.bt_task()
            task_shell = "btpython /www/server/panel/plugin/aliyundrive_backup/service.py"
            t.create_task('阿里云盘手动上传队列', 0, task_shell)
            return _public_return(True, "队列开始执行")
        except Exception as e:
            return _public_return(False, "创建手动任务失败: {}".format(e))

    # ------------------ 文件压缩相关 ------------------ #
    def get_time(self, format_str="%Y-%m-%d %H:%M:%S"):
        """获取当前时间字符串"""
        return time.strftime(format_str, time.localtime())

    def GetFileList(self, path, file_list, ext_map=None, exclude_dirs=None, base_root=None, visited=None):
        """
        递归获取目录下所有文件（排除指定扩展名和目录）。
        不跟随跑到备份根目录之外的符号链接，并用 inode 挡住目录环。
        ext_map: 排除的扩展名列表，如 ['log', 'png']，大小写不敏感
        exclude_dirs: 排除的目录名列表，如 ['node_modules', '.git']
        """
        ext_map = _normalize_ext_set(ext_map)
        if not isinstance(exclude_dirs, set):
            exclude_dirs = set(str(item).strip() for item in (exclude_dirs or []) if str(item).strip())
        if base_root is None:
            base_root = os.path.realpath(path)
        if visited is None:
            visited = set()
            try:
                st_root = os.stat(base_root)
                visited.add((st_root.st_dev, st_root.st_ino))
            except OSError:
                pass
        try:
            if not os.path.exists(path):
                print("路径不存在: {}".format(_safe_text(path)))
                return
            if not os.path.isdir(path):
                print("路径不是目录: {}".format(_safe_text(path)))
                return
            try:
                names = os.listdir(path)
            except (OSError, PermissionError) as e:
                print("GetFileList 访问路径 {} 时出错: {}".format(_safe_text(path), _safe_text(e)))
                return
            for name in names:
                file_path = os.path.join(path, name)
                try:
                    if os.path.isdir(file_path):
                        if name in exclude_dirs:
                            continue
                        real_dir = os.path.realpath(file_path)
                        if not _path_is_inside(base_root, real_dir):
                            print("跳过指向备份目录之外的目录: {}".format(_safe_text(file_path)))
                            continue
                        try:
                            st = os.stat(real_dir)
                            key = (st.st_dev, st.st_ino)
                        except OSError as e:
                            print("跳过无法访问的目录: {} ({})".format(_safe_text(file_path), _safe_text(e)))
                            continue
                        if key in visited:
                            print("跳过已访问过的目录（避免符号链接成环）: {}".format(_safe_text(file_path)))
                            continue
                        visited.add(key)
                        self.GetFileList(file_path, file_list, ext_map, exclude_dirs, base_root, visited)
                    elif os.path.isfile(file_path):
                        real_file = os.path.realpath(file_path)
                        if not _path_is_inside(base_root, real_file):
                            print("跳过指向备份目录之外的文件: {}".format(_safe_text(file_path)))
                            continue
                        ext = os.path.splitext(name)[1].lstrip(".").lower()
                        if ext in ext_map:
                            continue
                        file_list.append(file_path)
                except (OSError, PermissionError) as e:
                    print("跳过无权限访问的路径: {} ({})".format(_safe_text(file_path), _safe_text(e)))
                    continue
        except Exception as e:
            print("GetFileList 异常: {}".format(_safe_text(e)))
            try:
                import traceback
                traceback.print_exc()
            except Exception:
                pass

    def Zip(self, sfile, dfile, ext_map=None, exclude_dirs=None):
        """
        压缩文件或目录为 zip
        sfile: 源文件/目录路径
        dfile: 目标 zip 文件路径
        ext_map: 排除的扩展名列表（可选）
        exclude_dirs: 排除的目录名列表（可选）
        """
        self.last_zip_error = ""
        try:
            import zipfile
            filelists = []
            if os.path.isdir(sfile):
                # 获取目录下所有文件（应用过滤规则），并记住根目录真实路径
                base_root = os.path.realpath(sfile)
                visited = set()
                try:
                    st_root = os.stat(base_root)
                    visited.add((st_root.st_dev, st_root.st_ino))
                except OSError:
                    pass
                self.GetFileList(sfile, filelists, ext_map, exclude_dirs, base_root, visited)
                # 使用绝对路径，确保路径替换正确
                base_path = os.path.abspath(sfile)
            else:
                # 单个文件
                base_path = os.path.dirname(os.path.abspath(sfile))
                filelists.append(os.path.abspath(sfile))

            if not filelists:
                if os.path.isdir(sfile):
                    try:
                        os.listdir(sfile)
                        self.last_zip_error = "目录里没有可备份的文件。目录可能是空的，或排除规则把文件都滤掉了"
                    except OSError as exc:
                        self.last_zip_error = "无法读取目录：{}".format(exc)
                else:
                    self.last_zip_error = "路径不存在或不是可压缩的文件"
                print(self.last_zip_error)
                return False

            print("找到 {} 个文件需要压缩".format(len(filelists)))

            # 确保目标目录存在
            dfile_dir = os.path.dirname(dfile)
            if dfile_dir and not os.path.exists(dfile_dir):
                try:
                    os.makedirs(dfile_dir)
                except Exception as e:
                    self.last_zip_error = "无法创建压缩文件目录：{}".format(e)
                    print(self.last_zip_error)
                    return False

            # 检查目标文件是否可写
            try:
                # 先尝试创建文件
                test_f = open(dfile, 'wb')
                test_f.close()
                os.remove(dfile)
            except Exception as e:
                self.last_zip_error = "无法写入压缩文件：{}".format(e)
                print(self.last_zip_error)
                return False

            f = zipfile.ZipFile(dfile, 'w', zipfile.ZIP_DEFLATED, allowZip64=True)
            success_count = 0
            skip_count = 0
            for item in filelists:
                if os.path.isfile(item):
                    # 计算在 zip 中的相对路径
                    item_abs = os.path.abspath(item)
                    # 移除基础路径，保留相对路径
                    arcname = os.path.relpath(item_abs, base_path)
                    # 确保使用正斜杠（zip 标准）
                    arcname = arcname.replace('\\', '/')
                    # 移除开头的斜杠
                    if arcname.startswith('/'):
                        arcname = arcname[1:]
                    
                    # 清理文件名中的无效 UTF-8 字符（surrogate pairs）
                    # 移除所有 surrogate 字符（U+D800 到 U+DFFF）
                    safe_arcname = ''.join(
                        char for char in arcname 
                        if not (0xD800 <= ord(char) <= 0xDFFF)
                    )
                    # 确保可以编码为 UTF-8
                    try:
                        safe_arcname.encode('utf-8')
                    except UnicodeEncodeError:
                        # 如果仍有问题，使用 replace 策略
                        safe_arcname = safe_arcname.encode('utf-8', errors='replace').decode('utf-8', errors='replace')
                        # 再次移除 surrogate
                        safe_arcname = ''.join(
                            char for char in safe_arcname 
                            if not (0xD800 <= ord(char) <= 0xDFFF)
                        )
                    
                    try:
                        f.write(item, safe_arcname)
                        success_count += 1
                    except (UnicodeEncodeError, UnicodeDecodeError) as e:
                        # 编码错误，跳过该文件
                        skip_count += 1
                        try:
                            safe_item = item.encode('utf-8', errors='replace').decode('utf-8', errors='replace')
                            print("跳过无法编码的文件: {}".format(safe_item))
                        except:
                            print("跳过无法编码的文件（文件名包含无效字符）")
                        continue
                    except Exception as e:
                        # 其他错误
                        skip_count += 1
                        try:
                            safe_item = item.encode('utf-8', errors='replace').decode('utf-8', errors='replace')
                            safe_msg = str(e).encode('utf-8', errors='replace').decode('utf-8', errors='replace')
                            print("压缩文件 {} 时出错: {}".format(safe_item, safe_msg))
                        except:
                            print("压缩文件时出错（无法显示文件名）")
                        continue
            f.close()
            
            # 确保文件已写入磁盘
            import sys
            if hasattr(sys, 'stdout'):
                sys.stdout.flush()
            
            # 验证文件确实存在且大小大于 0
            if not os.path.exists(dfile):
                self.last_zip_error = "压缩文件没有生成"
                print(self.last_zip_error)
                return False
            
            file_size = os.path.getsize(dfile)
            if file_size == 0:
                self.last_zip_error = "压缩结果是空文件"
                print(self.last_zip_error)
                try:
                    os.remove(dfile)
                except:
                    pass
                return False
            
            if skip_count > 0:
                print("警告：跳过了 {} 个无法编码的文件".format(skip_count))
            
            if success_count == 0:
                self.last_zip_error = "没有成功写入任何文件，跳过了 {} 个无法读取或无法编码的文件".format(skip_count)
                print(self.last_zip_error)
                try:
                    os.remove(dfile)
                except:
                    pass
                return False
            
            # 使用规范化路径打印
            normalized_path = os.path.abspath(dfile)
            print("成功压缩 {} 个文件到 {}，文件大小: {} 字节".format(success_count, normalized_path, file_size))
            return True
        except Exception as e:
            try:
                safe_msg = str(e).encode('utf-8', errors='replace').decode('utf-8', errors='replace')
            except Exception:
                safe_msg = "无法显示错误信息"
            if "No space" in safe_msg or "No space left" in safe_msg:
                self.last_zip_error = "磁盘空间不足，压缩写到一半失败：{}".format(safe_msg)
            else:
                self.last_zip_error = "压缩异常：{}".format(safe_msg)
            print(self.last_zip_error)
            try:
                import traceback
                traceback.print_exc()
            except:
                pass
            return False

    # ------------------ 文件管理相关 ------------------ #
    def _resolve_drive_access(self, drive_id=None):
        """返回 (access_token, drive_id, err)。err 为空表示成功。"""
        token_info, token_err = _get_valid_token(auto_refresh=True)
        if token_err or not token_info:
            return None, None, token_err.get("msg") if token_err else "尚未登录，请先扫码登录"
        token_info, drive_err = self._ensure_drive_info(token_info)
        if not token_info or (drive_err and not drive_err.get("status")):
            return None, None, drive_err.get("msg") if drive_err else "获取 drive 信息失败"
        access_token = token_info.get("access_token")
        if drive_id is None:
            drive_id = token_info.get("effective_drive_id") or token_info.get("default_drive_id")
        if not access_token or not drive_id:
            return None, None, "未获取到 drive_id 或 access_token"
        return access_token, drive_id, None

    def _post_drive(self, url, body, timeout=30):
        """
        带登录态 POST。access_token 过期时刷新并重试一次。
        返回 (resp, err_msg)，err_msg 为空表示拿到了 HTTP 响应。
        """
        if requests is None:
            return None, "服务器未安装 requests 模块"
        token_info, token_err = _get_valid_token(auto_refresh=True)
        if token_err or not token_info or not token_info.get("access_token"):
            return None, token_err.get("msg") if token_err else "尚未登录，请先扫码登录"
        try:
            resp = requests.post(url, headers=_bearer_headers(token_info.get("access_token")), json=body, timeout=timeout)
        except Exception as e:
            return None, str(e)
        if resp.status_code != 401:
            return resp, None
        token_info, token_err = _get_valid_token(auto_refresh=True, force_refresh=True)
        if token_err or not token_info or not token_info.get("access_token"):
            return None, token_err.get("msg") if token_err else "Token 已过期，请重新扫码登录"
        try:
            resp = requests.post(url, headers=_bearer_headers(token_info.get("access_token")), json=body, timeout=timeout)
        except Exception as e:
            return None, str(e)
        return resp, None

    def list_drive_items(self, parent_file_id, drive_id=None, file_type=None):
        """
        分页列出目录下的全部条目。
        file_type: 'file' / 'folder' / None
        返回: (success, msg, items)
        """
        if requests is None:
            return False, "服务器未安装 requests 模块", None
        _access_token, drive_id, err = self._resolve_drive_access(drive_id)
        if err:
            return False, err, None

        items = []
        marker = ""
        seen_markers = set()
        list_url = BASE_URL + "/adrive/v1.0/openFile/list"
        for _page in range(200):
            body = {
                "drive_id": drive_id,
                "parent_file_id": parent_file_id,
                "limit": 100,
                "order_by": "updated_at",
                "order_direction": "DESC",
            }
            if file_type:
                body["type"] = file_type
            if marker:
                body["marker"] = marker
            list_resp, post_err = self._post_drive(list_url, body, timeout=30)
            if post_err:
                return False, "列出文件异常: {}".format(post_err), None
            if list_resp.status_code != 200:
                return False, "列出文件失败，HTTP 状态码: {}，响应: {}".format(
                    list_resp.status_code, _resp_err_text(list_resp)
                ), None
            data = list_resp.json()
            items.extend(data.get("items") or [])
            next_marker = data.get("next_marker") or ""
            if not next_marker or next_marker in seen_markers:
                break
            seen_markers.add(next_marker)
            marker = next_marker
        return True, "获取文件列表成功", items

    def list_files_in_folder(self, parent_file_id, drive_id=None, file_type='file'):
        """
        列出指定目录下的文件（会翻页，直到没有 next_marker）。
        返回: (success, msg, files_list)
        """
        return self.list_drive_items(parent_file_id, drive_id=drive_id, file_type=file_type)

    def ensure_drive_folder(self, parent_file_id, folder_name, drive_id=None):
        """
        确保云盘目录存在并返回已有目录的 file_id。
        同名时复用，不再 auto_rename 出 site(1) 这类副本。
        返回: (file_id 或 None, err_msg)
        """
        folder_name = str(folder_name or "").strip()
        if not folder_name:
            return None, "文件夹名为空"
        if "/" in folder_name or "\\" in folder_name:
            return None, "文件夹名不能包含斜杠: {}".format(folder_name)

        _access_token, drive_id, err = self._resolve_drive_access(drive_id)
        if err:
            return None, err

        ok, msg, items = self.list_drive_items(parent_file_id, drive_id=drive_id, file_type="folder")
        if not ok:
            return None, msg
        for item in items or []:
            if item.get("name") == folder_name and item.get("type") == "folder" and item.get("file_id"):
                return item.get("file_id"), ""

        create_body = {
            "drive_id": drive_id,
            "parent_file_id": parent_file_id,
            "name": folder_name,
            "type": "folder",
            "check_name_mode": "refuse",
        }
        create_resp, post_err = self._post_drive(BASE_URL + "/adrive/v1.0/openFile/create", create_body, timeout=30)
        if post_err:
            return None, "创建文件夹异常: {}".format(post_err)
        if create_resp.status_code == 200:
            file_id = (create_resp.json() or {}).get("file_id")
            if file_id:
                return file_id, ""
            return None, "创建文件夹成功但未返回 file_id"

        # 并发时可能刚好被别人建好，再查一次；查不到就返回创建错误，避免再改名复制一份
        ok2, _msg2, items2 = self.list_drive_items(parent_file_id, drive_id=drive_id, file_type="folder")
        if ok2:
            for item in items2 or []:
                if item.get("name") == folder_name and item.get("type") == "folder" and item.get("file_id"):
                    return item.get("file_id"), ""
        return None, "创建文件夹失败，HTTP 状态码: {}，响应: {}".format(
            create_resp.status_code, _resp_err_text(create_resp)
        )

    def delete_file_in_drive(self, file_id, drive_id=None):
        """
        删除云盘中的文件
        file_id: 要删除的文件 ID
        drive_id: drive_id（可选）
        返回: (success, msg)
        """
        if requests is None:
            return False, "服务器未安装 requests 模块"
        _access_token, drive_id, err = self._resolve_drive_access(drive_id)
        if err:
            return False, err
        delete_resp, post_err = self._post_drive(
            BASE_URL + "/adrive/v1.0/openFile/recyclebin/trash",
            {"drive_id": drive_id, "file_id": file_id},
            timeout=30,
        )
        if post_err:
            return False, "删除文件异常: {}".format(post_err)
        if delete_resp.status_code != 200:
            return False, "删除文件失败，HTTP 状态码: {}，响应: {}".format(
                delete_resp.status_code, _resp_err_text(delete_resp)
            )
        return True, "删除文件成功"

    def cleanup_old_backups(self, parent_file_id, keep_count, file_prefix, drive_id=None):
        """
        清理旧的备份文件，只保留最新的 keep_count 个
        parent_file_id: 父目录 ID
        keep_count: 保留数量（0=不限制）
        file_prefix: 文件名前缀（如 "站点名_web_" 或 "数据库名_db_"）
        drive_id: drive_id（可选）
        返回: (deleted_count, msg)
        """
        if keep_count <= 0:
            return 0, "备份数量限制为 0（不限制），跳过清理"
        
        success, msg, files = self.list_files_in_folder(parent_file_id, drive_id, file_type='file')
        if not success:
            return 0, "无法列出文件，跳过清理: {}".format(msg)
        
        if not files or len(files) <= keep_count:
            return 0, "文件数量未超过限制，无需清理"
        
        # 过滤出匹配前缀的文件
        matching_files = []
        for file in files:
            file_name = file.get("name", "")
            if file_name.startswith(file_prefix):
                matching_files.append(file)
        
        if len(matching_files) <= keep_count:
            return 0, "匹配文件数量未超过限制，无需清理"
        
        # 按更新时间排序（已从 API 返回 DESC 排序，但为了保险再排一次）
        matching_files.sort(key=lambda x: x.get("updated_at") or x.get("created_at") or "", reverse=True)
        
        # 删除超过限制的文件
        files_to_delete = matching_files[keep_count:]
        deleted_count = 0
        for file in files_to_delete:
            file_id = file.get("file_id")
            file_name = file.get("name", "")
            if file_id:
                success, msg = self.delete_file_in_drive(file_id, drive_id)
                if success:
                    deleted_count += 1
                    print("已删除旧备份文件: {}".format(file_name))
                else:
                    print("删除旧备份文件失败 {}: {}".format(file_name, msg))
        
        return deleted_count, "已清理 {} 个旧备份文件".format(deleted_count)

    # ------------------ 上传文件到阿里云盘 ------------------ #
    def _part_upload_urls(self, drive_id, file_id, upload_id, part_numbers):
        """向 getUploadUrl 领取指定分片的预签名地址。返回 (dict, err)。"""
        found = {}
        for offset in range(0, len(part_numbers), 100):
            batch = part_numbers[offset:offset + 100]
            body = {
                "drive_id": drive_id,
                "file_id": file_id,
                "upload_id": upload_id,
                "part_info_list": [{"part_number": number} for number in batch],
            }
            resp, post_err = self._post_drive(BASE_URL + "/adrive/v1.0/openFile/getUploadUrl", body, timeout=60)
            if post_err:
                return None, "获取分片上传地址失败: {}".format(post_err)
            if resp.status_code != 200:
                return None, "获取分片上传地址失败，HTTP 状态码: {}，响应: {}".format(
                    resp.status_code, _resp_err_text(resp)
                )
            for part in resp.json().get("part_info_list") or []:
                try:
                    number = int(part.get("part_number"))
                except (TypeError, ValueError):
                    continue
                if part.get("upload_url"):
                    found[number] = part.get("upload_url")
        return found, None

    def upload_file_to_drive(self, local_file_path, parent_file_id=None, file_name=None):
        """
        分片上传本地文件到阿里云盘。默认每片 16MB，单片失败会刷新地址后重试。
        返回: (success, msg, result_data)
        """
        if requests is None:
            return False, "服务器未安装 requests 模块", None
        if not os.path.isfile(local_file_path):
            return False, "本地文件不存在: {}".format(local_file_path), None

        token_info, token_err = _get_valid_token(auto_refresh=True)
        if token_err:
            return False, token_err.get("msg", "获取 token 失败"), None
        if not token_info.get("access_token"):
            return False, "token 信息中缺少 access_token", None

        token_info, drive_err = self._ensure_drive_info(token_info)
        if drive_err and not drive_err.get("status"):
            return False, drive_err.get("msg"), None

        if file_name is None:
            file_name = os.path.basename(local_file_path)
        if parent_file_id is None:
            parent_file_id = token_info.get("folder_id") or "root"
        drive_id = token_info.get("effective_drive_id") or token_info.get("default_drive_id")
        if not drive_id:
            return False, "未获取到 drive_id", None

        try:
            file_size = os.path.getsize(local_file_path)
            part_count, part_size = _plan_upload_parts(file_size)
            print("准备分片上传: {}，大小 {} 字节，共 {} 片，每片最多 {} 字节".format(
                _safe_text(file_name), file_size, part_count, part_size
            ))

            create_body = {
                "drive_id": drive_id,
                "parent_file_id": parent_file_id,
                "name": file_name,
                "type": "file",
                "check_name_mode": "auto_rename",
                "size": file_size,
                "part_info_list": [{"part_number": number} for number in range(1, part_count + 1)],
            }
            init_resp, post_err = self._post_drive(BASE_URL + "/adrive/v1.0/openFile/create", create_body, timeout=60)
            if post_err:
                return False, "初始化上传失败: {}".format(post_err), None
            if init_resp.status_code != 200:
                return False, "初始化上传失败，HTTP 状态码: {}，响应: {}".format(
                    init_resp.status_code, _resp_err_text(init_resp)
                ), None

            init_data = init_resp.json()
            if init_data.get("rapid_upload") is True and init_data.get("file_id") and not init_data.get("upload_id"):
                print("文件已秒传: {}".format(_safe_text(file_name)))
                return True, "上传成功", init_data

            upload_id = init_data.get("upload_id")
            file_id = init_data.get("file_id")
            resp_drive_id = init_data.get("drive_id") or drive_id
            if not upload_id or not file_id:
                return False, "初始化上传未返回 upload_id 或 file_id", None

            url_map = {}
            for part in init_data.get("part_info_list") or []:
                try:
                    number = int(part.get("part_number"))
                except (TypeError, ValueError):
                    continue
                if part.get("upload_url"):
                    url_map[number] = part.get("upload_url")

            missing = [number for number in range(1, part_count + 1) if not url_map.get(number)]
            if missing:
                found, err = self._part_upload_urls(resp_drive_id, file_id, upload_id, missing)
                if err:
                    return False, err, None
                url_map.update(found or {})

            still_missing = [number for number in range(1, part_count + 1) if not url_map.get(number)]
            if still_missing:
                return False, "有 {} 个分片没有拿到上传地址".format(len(still_missing)), None

            with open(local_file_path, "rb") as file_obj:
                for index in range(part_count):
                    part_number = index + 1
                    start = index * part_size
                    length = min(part_size, file_size - start)
                    if length < 0:
                        length = 0
                    uploaded = False
                    last_status = None
                    for attempt in range(5):
                        upload_url = url_map.get(part_number)
                        if not upload_url:
                            found, err = self._part_upload_urls(resp_drive_id, file_id, upload_id, [part_number])
                            if err:
                                return False, err, None
                            url_map.update(found or {})
                            upload_url = url_map.get(part_number)
                        if not upload_url:
                            last_status = "无上传地址"
                            continue
                        file_obj.seek(start)
                        blob = file_obj.read(length)
                        if len(blob) != length:
                            return False, "读取本地分片 {}/{} 不完整".format(part_number, part_count), None
                        try:
                            # 预签名地址本身已带签名，不能再加 Authorization 或 Content-Type
                            put_resp = requests.put(upload_url, data=blob, timeout=(20, 600))
                        except Exception as e:
                            last_status = _safe_text(e)
                            print("分片 {}/{} 第 {} 次上传失败: {}".format(part_number, part_count, attempt + 1, last_status))
                            if attempt < 4:
                                time.sleep(min(2 ** attempt, 16))
                            found, err = self._part_upload_urls(resp_drive_id, file_id, upload_id, [part_number])
                            if err:
                                return False, err, None
                            url_map.update(found or {})
                            continue
                        last_status = put_resp.status_code
                        if put_resp.status_code in (200, 201):
                            uploaded = True
                            break
                        print("分片 {}/{} 第 {} 次上传失败，HTTP {}".format(part_number, part_count, attempt + 1, last_status))
                        if attempt < 4:
                            time.sleep(min(2 ** attempt, 16))
                        found, err = self._part_upload_urls(resp_drive_id, file_id, upload_id, [part_number])
                        if err:
                            return False, err, None
                        url_map.update(found or {})
                    if not uploaded:
                        return False, "上传分片 {}/{} 失败：{}".format(
                            part_number, part_count, last_status
                        ), None
                    if part_count <= 20 or part_number == 1 or part_number == part_count or part_number % 10 == 0:
                        print("已上传分片 {}/{}".format(part_number, part_count))

            complete_body = {
                "drive_id": resp_drive_id,
                "file_id": file_id,
                "upload_id": upload_id,
            }
            complete_resp, post_err = self._post_drive(
                BASE_URL + "/adrive/v1.0/openFile/complete", complete_body, timeout=60
            )
            if post_err:
                return False, "完成上传失败: {}".format(post_err), None
            if complete_resp.status_code != 200:
                return False, "完成上传失败，HTTP 状态码: {}，响应: {}".format(
                    complete_resp.status_code, _resp_err_text(complete_resp)
                ), None
            return True, "上传成功", complete_resp.json()
        except Exception as e:
            return False, "上传过程异常: {}".format(e), None

    # ------------------ 日志相关 ------------------ #
    def add_log(self, title, content):
        """添加日志记录"""
        try:
            date_time = self.get_time()
            self.Db('log').add('title,content,create_time', (title, content, date_time))
        except Exception as e:
            pass

    def get_log(self, get):
        """获取上传日志"""
        try:
            db_obj = self.Db('log')
            logs = []
            
            # 检查方法是否存在，使用降级方案（统一使用 select()，不依赖 get()）
            has_order = hasattr(db_obj, 'order')
            has_select = hasattr(db_obj, 'select')
            has_limit = hasattr(db_obj, 'limit')
            
            try:
                if has_order and has_select:
                    # 完整功能：使用 order 和 select
                    logs = db_obj.order('id DESC').limit(100).select()
                elif has_select and has_limit:
                    # 降级方案2：使用 select 和 limit
                    logs = db_obj.limit(100).select()
                    if isinstance(logs, list) and len(logs) > 0:
                        try:
                            # 尝试按 id 降序排序（假设第一列是 id）
                            logs.sort(key=lambda x: x[0] if isinstance(x, (list, tuple)) and len(x) > 0 else 0, reverse=True)
                        except:
                            pass
                elif has_select:
                    # 降级方案3：只使用 select，获取所有数据
                    logs = db_obj.select()
                    if isinstance(logs, list) and len(logs) > 100:
                        logs = logs[:100]  # 只取前100条
                else:
                    # 最后的降级方案：直接执行 SQL
                    import sqlite3
                    db_file = _db_file()
                    if os.path.exists(db_file):
                        conn = sqlite3.connect(db_file)
                        conn.row_factory = sqlite3.Row
                        cursor = conn.cursor()
                        cursor.execute("SELECT * FROM log ORDER BY id DESC LIMIT 100")
                        rows = cursor.fetchall()
                        logs = [dict(row) for row in rows]
                        conn.close()
            except Exception as e:
                # 如果所有方法都失败，尝试直接执行 SQL
                try:
                    import sqlite3
                    db_file = _db_file()
                    if os.path.exists(db_file):
                        conn = sqlite3.connect(db_file)
                        conn.row_factory = sqlite3.Row
                        cursor = conn.cursor()
                        cursor.execute("SELECT * FROM log ORDER BY id DESC LIMIT 100")
                        rows = cursor.fetchall()
                        logs = [dict(row) for row in rows]
                        conn.close()
                except Exception as sql_e:
                    return _public_return(False, "获取日志失败: 数据库方法不可用，且直接 SQL 查询也失败: {}".format(str(sql_e)))
            
            # 确保返回的是列表格式
            if not isinstance(logs, list):
                logs = []
            
            # 确保日志数据格式正确（转换为字典列表）
            formatted_logs = []
            for log in logs:
                if isinstance(log, dict):
                    formatted_logs.append(log)
                elif isinstance(log, (list, tuple)):
                    try:
                        # 假设列顺序：id, title, content, create_time
                        if len(log) >= 4:
                            formatted_logs.append({
                                'id': log[0],
                                'title': log[1],
                                'content': log[2],
                                'create_time': log[3]
                            })
                    except:
                        pass
            
            return _public_return(True, "获取日志成功", {"log": formatted_logs})
        except Exception as e:
            import traceback
            err_msg = str(e)
            try:
                # 尝试获取更详细的错误信息
                tb = traceback.format_exc()
                if 'get' in tb.lower() and 'attribute' in tb.lower():
                    err_msg = "数据库模块缺少 get 方法，请重新打包插件并更新 mydb.py 文件。当前使用降级方案。"
                elif 'order' in tb.lower():
                    err_msg = "数据库模块缺少 order 方法，请重新打包插件并更新 mydb.py 文件"
            except:
                pass
            return _public_return(False, "获取日志失败: {}".format(err_msg))

    def remove_log(self, get):
        """清空日志"""
        try:
            self.Db('log').where('id>?', 0).delete()
            return _public_return(True, "操作成功")
        except Exception as e:
            return _public_return(False, "清空日志失败: {}".format(e))

    # ------------------ 退出登录 ------------------ #
    def logout(self, get):
        """退出登录，删除 token 文件"""
        try:
            if os.path.exists(TOKEN_FILE):
                os.remove(TOKEN_FILE)
                return _public_return(True, "已退出登录")
            else:
                return _public_return(True, "当前未登录")
        except Exception as e:
            return _public_return(False, "退出登录失败: {}".format(e))

    # ------------------ 默认入口 ------------------ #
    def index(self, get):
        """
        在面板中可用于检测插件是否正常，以及是否已登录。
        会自动尝试刷新 token，确保登录状态始终有效。
        """
        # 尝试获取有效 token（自动刷新）
        token_info, token_err = _get_valid_token(auto_refresh=True)
        refresh_failed = False
        if not (token_info and token_info.get("access_token")):
            # 刷新失败时本地 token 还在，就继续算已登录，避免更新后被要求重新扫码
            cached = _load_token()
            if cached and cached.get("access_token"):
                token_info = cached
                refresh_failed = bool(token_err)
        logined = bool(token_info and token_info.get("access_token"))
        
        # 读取版本信息
        version = "1.0"  # 默认版本
        try:
            import json
            info_file = os.path.join(plugin_path, "info.json")
            if os.path.exists(info_file):
                with open(info_file, "r", encoding="utf-8") as f:
                    info_data = json.load(f)
                    version = info_data.get("versions", version)
        except:
            pass
        
        msg = "aliyundrive_backup 插件正常"
        if not logined:
            msg = "尚未登录，请先扫码登录"
        
        try:
            _report_plugin_version()
        except Exception:
            pass
        return _public_return(True, msg, {
            "logined": logined,
            "version": version,
            "token_refreshed": token_info is not None and not refresh_failed
        })
    
    def poke_token(self, get):
        """
        周期性刷新 token，用于计划任务调用（例如每小时执行一次）。
        即使 token 还没过期，也会尝试刷新，确保保持活跃。
        """
        if requests is None:
            return _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")
        
        token_info, token_err = _get_valid_token(auto_refresh=True)
        if token_err:
            return token_err
        
        if not token_info or not token_info.get("access_token"):
            return _public_return(False, "尚未登录，请先扫码登录。")
        
        return _public_return(True, "Token 刷新成功，登录状态保持有效。", {
            "access_token": token_info.get("access_token")[:20] + "..." if token_info.get("access_token") else None,
            "expires_at": token_info.get("expires_at"),
            "update_time": token_info.get("update_time")
        })

    def get_dev_info(self, get):
        """
        获取开发人员及赞助商信息（通过中转接口）
        """
        if requests is None:
            return _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")
        
        try:
            url = PROXY_URL + "/dev_info/"
            resp = requests.get(url, timeout=10, verify=False)
            if resp.status_code != 200:
                return _public_return(False, "获取开发人员信息失败，HTTP 状态码: {}".format(resp.status_code))
            
            result = resp.json()
            if not result.get("status"):
                return _public_return(False, "获取开发人员信息失败: {}".format(result.get("msg", "未知错误")))
            
            data = result.get("data", [])
            return _public_return(True, "获取开发人员信息成功", data)
        except Exception as e:
            return _public_return(False, "请求开发人员信息接口异常: {}".format(e))

    def update_plugin(self, get):
        """下载线上安装包并覆盖插件文件。token、服务器标识和备份配置数据库不覆盖。"""
        if requests is None:
            return _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")
        try:
            resp = requests.get(PROXY_URL + "/version/", timeout=15, verify=True)
            if resp.status_code != 200:
                return _public_return(False, "获取版本信息失败，HTTP 状态码: {}".format(resp.status_code))
            result = resp.json()
            if not result.get("status"):
                return _public_return(False, "获取版本信息失败: {}".format(result.get("msg", "未知错误")))
            data = result.get("data") or {}
            latest = str(data.get("version") or "").strip()
            current = _read_local_version()
            force = str(getattr(get, "force", "") or "") == "1"
            if not latest:
                return _public_return(False, "线上没有版本号")
            if not force and not _version_newer(latest, current):
                return _public_return(True, "已是最新版本", {"version": current, "updated": False})
            url = str(data.get("download_url") or "").strip()
            written = _download_and_apply_update(url, plugin_path)
            try:
                _publish_plugin_icon()
            except Exception:
                pass
            new_version = _read_local_version()
            return _public_return(True, "已更新到 {}，请刷新页面".format(new_version), {
                "version": new_version,
                "updated": True,
                "files": written,
            })
        except Exception as e:
            return _public_return(False, "更新失败: {}".format(e))

    def get_version(self, get):
        """
        获取版本信息（通过中转接口）
        """
        if requests is None:
            return _public_return(False, "服务器未安装 requests 模块，请先安装后重试。")
        
        try:
            url = PROXY_URL + "/version/"
            resp = requests.get(url, timeout=10, verify=False)
            if resp.status_code != 200:
                return _public_return(False, "获取版本信息失败，HTTP 状态码: {}".format(resp.status_code))
            
            result = resp.json()
            if not result.get("status"):
                return _public_return(False, "获取版本信息失败: {}".format(result.get("msg", "未知错误")))
            
            data = result.get("data", {})
            return _public_return(True, "获取版本信息成功", data)
        except Exception as e:
            return _public_return(False, "请求版本信息接口异常: {}".format(e))


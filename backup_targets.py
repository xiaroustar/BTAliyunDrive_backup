#!/usr/bin/env python
# coding: utf-8
"""宝塔备份对象：数据库类型、Docker 数据卷路径、面板云存储参数。"""

import json
import os

# 只拒绝“整棵系统目录”。/www/wwwroot、/www/dk_project 这种业务目录不在这里。
_DENY_EXACT = {
    "/",
    "/root",
    "/etc",
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib64",
    "/boot",
    "/proc",
    "/sys",
    "/dev",
    "/var",
    "/www",
    "/home",
    "/opt",
    "/var/lib/docker",
}
_DENY_PREFIX = (
    "/www/server/",
    "/etc/",
    "/usr/",
    "/bin/",
    "/sbin/",
    "/lib/",
    "/lib64/",
    "/boot/",
    "/proc/",
    "/sys/",
    "/dev/",
    "/root/",
    "/var/lib/docker/overlay2/",
    "/var/lib/docker/containers/",
    "/var/lib/docker/image/",
)

_PANEL_TYPES = {
    "site": "site",
    "web": "site",
    "database": "database",
    "db": "database",
    "path": "path",
    "dir": "path",
    "directory": "path",
    "docker": "docker",
    "container": "docker",
    "compose": "docker",
}


def normalize_db_type(raw):
    """把面板里的数据库类型收成 mysql / pgsql / mongo / redis / unknown。"""
    text = str(raw or "").strip().lower()
    if text in ("", "mysql", "mariadb", "mysql/mariadb"):
        return "mysql"
    if text in ("pgsql", "postgresql", "postgres", "pg"):
        return "pgsql"
    if text in ("mongo", "mongodb"):
        return "mongo"
    if text in ("redis",):
        return "redis"
    if text in ("sqlite", "sqlite3"):
        return "sqlite"
    if text in ("sqlserver", "mssql"):
        return "sqlserver"
    return "unknown"


def panel_backup_folder(data_type):
    key = str(data_type or "").strip().lower()
    return _PANEL_TYPES.get(key, "other")


def parse_panel_upload_args(get, data_type=None):
    """面板计划任务会把本地文件路径以字符串或对象传进来。"""
    filename = None
    found_type = data_type
    if isinstance(get, str):
        filename = get
    elif isinstance(get, dict):
        filename = get.get("filename") or get.get("path") or get.get("file")
        if not found_type:
            found_type = get.get("data_type")
    elif get is not None:
        filename = getattr(get, "filename", None) or getattr(get, "path", None)
        if not found_type:
            found_type = getattr(get, "data_type", None)
    filename = str(filename or "").strip()
    return filename, panel_backup_folder(found_type)


def _norm_posix(path):
    raw = str(path or "").strip().replace("\\", "/")
    parts = []
    for part in raw.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            return ""
        parts.append(part)
    if not parts:
        return "/"
    return "/" + "/".join(parts)


def is_safe_posix_path(path):
    """备份 Docker 挂载时，拒绝根目录、面板程序目录和镜像层。按 Linux 路径判断。"""
    if not path or not isinstance(path, str):
        return False
    if "\x00" in path or "\n" in path or "\r" in path:
        return False
    norm = _norm_posix(path)
    if not norm.startswith("/"):
        return False
    if norm in _DENY_EXACT:
        return False
    for prefix in _DENY_PREFIX:
        if norm == prefix.rstrip("/") or norm.startswith(prefix):
            return False
    if len([part for part in norm.split("/") if part]) < 2:
        return False
    return True


def _inside(child, parent):
    child = _norm_posix(child)
    parent = _norm_posix(parent)
    if not child or not parent or child == "/" or parent == "/":
        return False
    if child == parent:
        return True
    return child.startswith(parent.rstrip("/") + "/")


def sources_from_inspect(inspect_obj, compose_path=None):
    """从 docker inspect 结果里挑出可以打包的卷和绑定目录。"""
    sources = []
    skipped = []
    seen = set()
    mounts = []
    if isinstance(inspect_obj, dict):
        mounts = inspect_obj.get("Mounts") or []
    for mount in mounts:
        if not isinstance(mount, dict):
            continue
        mount_type = str(mount.get("Type") or "").lower()
        path = ""
        arcname = ""
        if mount_type == "volume":
            name = str(mount.get("Name") or "").strip()
            if not name or "/" in name or ".." in name:
                continue
            path = "/var/lib/docker/volumes/{}/_data".format(name)
            arcname = "volumes/{}".format(name)
        elif mount_type == "bind":
            path = str(mount.get("Source") or "").strip()
            if compose_path and path and _inside(path, compose_path):
                continue
            arcname = "binds/" + path.strip("/").replace("/", "_")
        else:
            continue
        if not path or path in seen:
            continue
        if not is_safe_posix_path(path):
            skipped.append(path)
            continue
        seen.add(path)
        sources.append({"path": path, "arcname": arcname})
    return sources, skipped


def plan_docker_backup(kind, inspects, compose_path=None):
    """编排项目先收项目目录，再补项目目录以外的数据卷。"""
    sources = []
    skipped = []
    if kind == "volume":
        if compose_path and is_safe_posix_path(compose_path):
            sources.append({"path": compose_path, "arcname": "volume"})
        else:
            skipped.append(compose_path or "存储卷路径无效")
        return sources, skipped
    if kind == "compose" and compose_path:
        if is_safe_posix_path(compose_path):
            sources.append({"path": compose_path, "arcname": "project"})
        else:
            skipped.append(compose_path)
    seen = set(item["path"] for item in sources)
    for inspect_obj in inspects or []:
        found, rejected = sources_from_inspect(inspect_obj, compose_path if kind == "compose" else None)
        skipped.extend(rejected)
        for item in found:
            if item["path"] in seen:
                continue
            seen.add(item["path"])
            sources.append(item)
    return sources, skipped


def parse_docker_ps(text):
    items = []
    for line in str(text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except Exception:
            continue
        if not isinstance(row, dict):
            continue
        cid = str(row.get("ID") or row.get("Id") or row.get("id") or "").strip()
        name = str(row.get("Names") or row.get("Name") or row.get("name") or cid).strip()
        if name.startswith("/"):
            name = name[1:]
        if not cid:
            continue
        image = str(row.get("Image") or row.get("image") or "")
        status = str(row.get("Status") or row.get("status") or "")
        items.append({
            "target_id": "container:" + cid,
            "kind": "container",
            "name": name or cid[:12],
            "path": "",
            "container_id": cid,
            "detail": (image + " " + status).strip(),
        })
    return items


def is_anonymous_volume(name):
    """Docker 自动生成的匿名卷名是 64 位十六进制。"""
    text = str(name or "").strip()
    if len(text) != 64:
        return False
    return all(ch in "0123456789abcdefABCDEF" for ch in text)


def parse_volume_ls(text):
    """对应面板 /btdocker/volume/get_volume_list 与 /btdocker/backup/backup_volume。"""
    items = []
    for line in str(text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except Exception:
            continue
        if not isinstance(row, dict):
            continue
        name = str(row.get("Name") or row.get("name") or "").strip()
        if not name or "/" in name or ".." in name:
            continue
        mount = str(row.get("Mountpoint") or row.get("mountpoint") or "").strip()
        if not mount:
            mount = "/var/lib/docker/volumes/{}/_data".format(name)
        anonymous = is_anonymous_volume(name)
        items.append({
            "target_id": "volume:" + name,
            "kind": "volume",
            "name": name,
            "path": mount,
            "container_id": "",
            "anonymous": anonymous,
            "detail": "匿名卷，一键全选不会勾上" if anonymous else mount,
        })
    return items


def discover_docker():
    """本机容器、编排和存储卷。没有 docker 时返回空列表和原因。"""
    import subprocess
    targets = []
    errors = []
    try:
        proc = subprocess.run(
            ["docker", "ps", "-a", "--no-trunc", "--format", "{{json .}}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=20,
        )
        if proc.returncode == 0:
            targets.extend(parse_docker_ps(proc.stdout.decode("utf-8", "replace")))
        else:
            err = proc.stderr.decode("utf-8", "replace").strip()
            if err:
                errors.append(err.splitlines()[-1][:300])
    except Exception as exc:
        errors.append(str(exc))
    for cmd in (
        ["docker", "compose", "ls", "-a", "--format", "json"],
        ["docker-compose", "ls", "--format", "json"],
    ):
        try:
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
        except Exception:
            continue
        if proc.returncode == 0 and proc.stdout.strip():
            targets.extend(parse_compose_ls(proc.stdout.decode("utf-8", "replace")))
            break
    try:
        proc = subprocess.run(
            ["docker", "volume", "ls", "--format", "{{json .}}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=20,
        )
        if proc.returncode == 0:
            targets.extend(parse_volume_ls(proc.stdout.decode("utf-8", "replace")))
    except Exception as exc:
        errors.append(str(exc))
    seen = set()
    unique = []
    for item in targets:
        if item["target_id"] in seen:
            continue
        seen.add(item["target_id"])
        unique.append(item)
    hint = ""
    if not unique:
        hint = errors[0] if errors else "没有发现容器、编排或存储卷。请确认 Docker 已安装，并且当前用户可以执行 docker。"
    return unique, hint


def compose_project_of_name(name, projects):
    """容器名以编排项目名加连字符开头时，认为它属于该编排。取最长匹配。"""
    text = str(name or "")
    matched = ""
    for project in projects or []:
        project = str(project or "").strip()
        if not project:
            continue
        if text == project or text.startswith(project + "-"):
            if len(project) > len(matched):
                matched = project
    return matched


def find_container_by_name(name):
    """容器重建后编号会变。按当前名字找回还在的那个容器。"""
    import subprocess
    wanted = str(name or "").strip()
    if not wanted or "/" in wanted or "\n" in wanted or "\x00" in wanted:
        return None
    proc = subprocess.run(
        ["docker", "ps", "-a", "--format", "{{json .}}"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=20,
    )
    if proc.returncode != 0:
        return None
    for item in parse_docker_ps(proc.stdout.decode("utf-8", "replace")):
        if item.get("name") == wanted:
            return item
    return None


def docker_inspect_one(container_id):
    import subprocess
    proc = subprocess.run(
        ["docker", "inspect", container_id],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=30,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", "replace").strip()
        raise RuntimeError(err or "docker inspect 失败")
    data = json.loads(proc.stdout.decode("utf-8", "replace") or "[]")
    if isinstance(data, list) and data:
        return data[0]
    if isinstance(data, dict):
        return data
    return {}


def compose_container_ids(project):
    import subprocess
    proc = subprocess.run(
        ["docker", "ps", "-aq", "--filter", "label=com.docker.compose.project=" + project],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=20,
    )
    if proc.returncode != 0:
        return []
    return [line.strip() for line in proc.stdout.decode("utf-8", "replace").splitlines() if line.strip()]


def parse_compose_ls(text):
    text = str(text or "").strip()
    if not text:
        return []
    rows = []
    try:
        parsed = json.loads(text)
        if isinstance(parsed, list):
            rows = parsed
        elif isinstance(parsed, dict):
            rows = [parsed]
    except Exception:
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except Exception:
                continue
            if isinstance(row, dict):
                rows.append(row)
    items = []
    for row in rows:
        name = str(row.get("Name") or row.get("name") or "").strip()
        if not name:
            continue
        config_files = row.get("ConfigFiles") or row.get("config_files") or row.get("ConfigFile") or ""
        if isinstance(config_files, list):
            config_files = config_files[0] if config_files else ""
        path = ""
        if config_files:
            config = str(config_files).split(",")[0].strip().replace("\\", "/")
            path = config.rsplit("/", 1)[0] if "/" in config else ""
        status = str(row.get("Status") or row.get("status") or "")
        items.append({
            "target_id": "compose:" + name,
            "kind": "compose",
            "name": name,
            "path": path,
            "container_id": "",
            "detail": status,
        })
    return items


_BLOCKED_BACKUP_PREFIXES = (
    "/etc",
    "/usr",
    "/bin",
    "/sbin",
    "/boot",
    "/dev",
    "/proc",
    "/sys",
    "/lib",
    "/lib64",
    "/root",
    "/run",
    "/www/server",
    "/var/lib",
)


def normalize_backup_dir(path):
    """把用户选的目录收成绝对路径。系统目录和根目录不能备份。"""
    raw = str(path or "").strip().replace("\\", "/")
    if not raw or "\x00" in raw or not raw.startswith("/"):
        return False, "请填写服务器上的绝对路径"
    parts = []
    for part in raw.split("/"):
        if part in ("", "."):
            continue
        if part == "..":
            if parts:
                parts.pop()
            continue
        parts.append(part)
    norm = "/" + "/".join(parts) if parts else "/"
    if norm == "/":
        return False, "不能备份整个根目录"
    for prefix in _BLOCKED_BACKUP_PREFIXES:
        if norm == prefix or norm.startswith(prefix + "/"):
            return False, "系统目录不能做目录备份"
    return True, norm


def backup_dir_cloud_name(server_ip, dir_path):
    """云盘上的目录名：服务器IP_目录名。"""
    ok, norm = normalize_backup_dir(dir_path)
    base = (norm if ok else str(dir_path or "")).rstrip("/").split("/")[-1] or "dir"
    ip = str(server_ip or "").strip().replace(":", "_")
    ip = "".join(ch for ch in ip if ch.isalnum() or ch in "._-") or "server"
    name = "".join("_" if ch in "/\\" else ch for ch in base).strip(" .") or "dir"
    cloud = "{}_{}".format(ip, name)
    if len(cloud) > 80:
        cloud = cloud[:80].rstrip(" .")
    return cloud or "server_dir"

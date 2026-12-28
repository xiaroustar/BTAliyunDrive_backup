#!/usr/bin/python
# coding: utf-8
# 阿里云盘备份服务脚本（由计划任务调用）

import sys
import os
import time

basedir = os.path.abspath(os.path.dirname(__file__))
plugin_path = "/www/server/panel/plugin/aliyundrive_backup/"
try:
    os.chdir("/www/server/panel")
    sys.path.append("class/")
except Exception:
    os.chdir(os.path.join(basedir, '..', '..'))
    sys.path.append("class/")
    plugin_path = basedir.rstrip('/') + '/'

if plugin_path not in sys.path:
    sys.path.append(plugin_path)

try:
    import public
except ImportError:
    public = None

try:
    import requests
except ImportError:
    print("错误：未安装 requests 模块，请先执行: pip install requests")
    sys.exit(1)

try:
    from aliyundrive_backup_main import aliyundrive_backup_main, _get_valid_token, _load_token, _server_ip, _report_plugin_version, WebhookNotifier, effective_exclude_dirs
    import backup_targets
except ImportError:
    print("无法导入 aliyundrive_backup_main 模块")
    sys.exit(1)

# 规范化路径，避免双斜杠
runtime_path = os.path.join(plugin_path.rstrip('/'), 'runtime')

def ensure_runtime_dir():
    """确保运行时目录存在"""
    if not os.path.exists(runtime_path):
        os.makedirs(runtime_path)

def cleanup_runtime_dir():
    """
    清掉导出用的 sql。
    上传失败的 zip 保留 7 天，方便排查；成功的 zip 在上传后已经删掉。
    """
    try:
        if not os.path.exists(runtime_path):
            return
        now = time.time()
        keep_seconds = 7 * 24 * 3600
        for item in os.listdir(runtime_path):
            item_path = os.path.join(runtime_path, item)
            if not os.path.isfile(item_path):
                continue
            if item.endswith(".sql"):
                os.remove(item_path)
            elif item.endswith(".zip"):
                try:
                    if now - os.path.getmtime(item_path) > keep_seconds:
                        os.remove(item_path)
                        print("已删除超过 7 天的本地失败备份: {}".format(item))
                except OSError:
                    pass
    except Exception as e:
        print("清理运行时目录失败: {}".format(e))


def _mysql_cnf_quote(value):
    text = str(value).replace("\\", "\\\\").replace('"', '\\"')
    return '"{}"'.format(text)


def _detect_mysql_socket():
    """从常见配置和路径里找真实存在的 MySQL socket。找不到就改走 TCP。"""
    sockets = []
    configs = (
        "/etc/my.cnf",
        "/www/server/mysql/my.cnf",
        "/www/server/mysql/etc/my.cnf",
        "/etc/mysql/my.cnf",
    )
    for cfg in configs:
        try:
            if not os.path.isfile(cfg):
                continue
            with open(cfg, "r", encoding="utf-8", errors="ignore") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#") or line.startswith(";"):
                        continue
                    if line.lower().startswith("socket"):
                        _key, _sep, val = line.partition("=")
                        val = val.strip().strip('"').strip("'")
                        if val:
                            sockets.append(val)
        except Exception:
            continue
    sockets.extend((
        "/tmp/mysql.sock",
        "/www/server/data/mysql.sock",
        "/var/lib/mysql/mysql.sock",
        "/run/mysqld/mysqld.sock",
    ))
    for path in sockets:
        if path and os.path.exists(path):
            return path
    return None


def _find_mysqldump():
    candidates = (
        "/www/server/mysql/bin/mysqldump",
        "/usr/local/mysql/bin/mysqldump",
        "/usr/bin/mysqldump",
        "/usr/local/bin/mysqldump",
    )
    for path in candidates:
        if os.path.isfile(path):
            return path
    return "mysqldump"


def dump_database(db_name, port, password, sql_file):
    """
    用参数数组调用 mysqldump，密码放在 0600 的临时配置里。
    错误输出不写入 sql 文件。
    返回 (ok, message)。
    """
    import subprocess
    import tempfile

    if not db_name or not str(db_name).strip():
        return False, "数据库名为空"
    if "\n" in str(password) or "\r" in str(password):
        return False, "MySQL 密码包含换行，无法安全写入配置，请改成单行密码"

    try:
        port_num = int(str(port).strip())
    except (TypeError, ValueError):
        port_num = 3306

    cnf_path = None
    try:
        fd, cnf_path = tempfile.mkstemp(prefix="aliyun_mysql_", suffix=".cnf")
        os.close(fd)
        try:
            os.chmod(cnf_path, 0o600)
        except OSError:
            pass
        lines = [
            "[client]",
            "user=root",
            "password={}".format(_mysql_cnf_quote(password)),
            "port={}".format(port_num),
            "default-character-set=utf8mb4",
        ]
        socket_path = _detect_mysql_socket()
        if socket_path:
            lines.append("socket={}".format(_mysql_cnf_quote(socket_path)))
            print("使用 MySQL socket: {}".format(socket_path))
        else:
            lines.append("host=127.0.0.1")
            print("未找到 MySQL socket，改用 127.0.0.1:{}".format(port_num))
        with open(cnf_path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")

        cmd = [
            _find_mysqldump(),
            "--defaults-extra-file={}".format(cnf_path),
            "--single-transaction",
            "--routines",
            "--events",
            "--hex-blob",
            "--opt",
            "--default-character-set=utf8mb4",
            "--databases",
            str(db_name),
        ]
        with open(sql_file, "wb") as out:
            proc = subprocess.run(cmd, stdout=out, stderr=subprocess.PIPE)
        err = ""
        if proc.stderr:
            err = proc.stderr.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            detail = err or "mysqldump 退出码 {}".format(proc.returncode)
            return False, detail[-1000:]
        if not os.path.exists(sql_file) or os.path.getsize(sql_file) == 0:
            return False, err[-1000:] or "导出文件为空"
        if err:
            print("mysqldump 提示: {}".format(err[-500:]))
        return True, ""
    except Exception as e:
        return False, str(e)
    finally:
        if cnf_path and os.path.exists(cnf_path):
            try:
                os.remove(cnf_path)
            except OSError:
                pass


def _find_bin(candidates):
    for path in candidates:
        if path and os.path.isfile(path):
            return path
    return candidates[-1] if candidates else ""


def _load_panel_database(db_id, db_name):
    if public is None:
        return {"name": db_name, "type": "MySQL"}
    row = None
    try:
        if db_id not in (None, ""):
            row = public.M("databases").where("id=?", int(db_id)).find()
    except Exception:
        row = None
    if not isinstance(row, dict):
        try:
            row = public.M("databases").where("name=?", db_name).find()
        except Exception:
            row = None
    if not isinstance(row, dict):
        return {"name": db_name, "type": "MySQL"}
    return row


def _run_dump(cmd, out_file, env=None):
    import subprocess
    try:
        with open(out_file, "wb") as handle:
            proc = subprocess.run(cmd, stdout=handle, stderr=subprocess.PIPE, env=env)
        err = ""
        if proc.stderr:
            err = proc.stderr.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            return False, (err or "退出码 {}".format(proc.returncode))[-1000:]
        if not os.path.exists(out_file) or os.path.getsize(out_file) == 0:
            return False, err[-1000:] or "导出文件为空"
        return True, ""
    except Exception as exc:
        return False, str(exc)


def dump_database_engine(engine, panel_row, mysql_port, mysql_root, out_file):
    """按面板里的数据库类型导出。MySQL 仍用 root；其余用库自己的账号。"""
    name = str(panel_row.get("name") or "").strip()
    user = str(panel_row.get("username") or "").strip()
    password = panel_row.get("password") or ""
    try:
        db_port = int(panel_row.get("port") or 0)
    except (TypeError, ValueError):
        db_port = 0
    if engine == "mysql":
        return dump_database(name, mysql_port, mysql_root, out_file)
    if engine == "pgsql":
        port = db_port or 5432
        binary = _find_bin(("/www/server/pgsql/bin/pg_dump", "/usr/bin/pg_dump", "/usr/local/bin/pg_dump", "pg_dump"))
        env = os.environ.copy()
        if password:
            env["PGPASSWORD"] = str(password)
        cmd = [binary, "-h", "127.0.0.1", "-p", str(port), "-U", user or "postgres", "-d", name, "--no-password"]
        return _run_dump(cmd, out_file, env)
    if engine == "mongo":
        port = db_port or 27017
        binary = _find_bin(("/www/server/mongodb/bin/mongodump", "/usr/bin/mongodump", "/usr/local/bin/mongodump", "mongodump"))
        cmd = [binary, "--host", "127.0.0.1", "--port", str(port), "--db", name, "--archive=" + out_file]
        if user:
            cmd.extend(["--username", user, "--password", str(password), "--authenticationDatabase", "admin"])
        import subprocess
        try:
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            err = proc.stderr.decode("utf-8", errors="replace").strip() if proc.stderr else ""
            if proc.returncode != 0:
                return False, (err or "mongodump 退出码 {}".format(proc.returncode))[-1000:]
            if not os.path.exists(out_file) or os.path.getsize(out_file) == 0:
                return False, err[-1000:] or "导出文件为空"
            return True, ""
        except Exception as exc:
            return False, str(exc)
    if engine == "redis":
        port = db_port or 6379
        binary = _find_bin(("/www/server/redis/src/redis-cli", "/usr/bin/redis-cli", "/usr/local/bin/redis-cli", "redis-cli"))
        cmd = [binary, "-h", "127.0.0.1", "-p", str(port)]
        if password:
            cmd.extend(["-a", str(password)])
        cmd.extend(["--rdb", out_file])
        import subprocess
        try:
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
            err = proc.stderr.decode("utf-8", errors="replace").strip() if proc.stderr else ""
            if proc.returncode != 0:
                return False, (err or "redis-cli 退出码 {}".format(proc.returncode))[-1000:]
            if not os.path.exists(out_file) or os.path.getsize(out_file) == 0:
                return False, err[-1000:] or "导出文件为空"
            return True, ""
        except Exception as exc:
            return False, str(exc)
    if engine == "sqlite":
        src = str(panel_row.get("path") or "").strip()
        if not src or not os.path.isfile(src):
            return False, "SQLite 数据库文件不存在"
        import shutil
        shutil.copyfile(src, out_file)
        return True, ""
    if engine == "sqlserver":
        return False, "SQLServer 还没有接到导出命令，本次不会用 mysqldump 去备份它"
    return False, "暂不支持的数据库类型"


def _path_has_payload(path):
    """目录里至少有一个非空文件，才值得打进备份包。"""
    if os.path.isfile(path) and not os.path.islink(path):
        try:
            return os.path.getsize(path) > 0
        except OSError:
            return False
    if not os.path.isdir(path):
        return False
    for root, _dirs, files in os.walk(path, followlinks=False):
        for name in files:
            file_path = os.path.join(root, name)
            if os.path.islink(file_path):
                continue
            try:
                if os.path.getsize(file_path) > 0:
                    return True
            except OSError:
                continue
    return False


def _remember_packed_volumes(covered, packed_volumes, kind, show_name):
    """编排或容器上传成功后，记下已经打进去的卷，避免再单独传一份。"""
    if kind not in ("compose", "container"):
        return
    label = ("编排 " if kind == "compose" else "容器 ") + str(show_name or "")
    for vol_name in packed_volumes or []:
        if vol_name and vol_name not in covered:
            covered[vol_name] = label


def archive_docker_target(target, archive_path):
    """打包 Compose 项目目录，以及容器数据卷。不打包镜像层。"""
    import json
    import shutil
    import tarfile
    kind = target.get("kind")
    name = target.get("name") or "docker"
    inspects = []
    compose_path = target.get("path") or ""
    packed_volumes = []
    if kind == "compose":
        for cid in backup_targets.compose_container_ids(name):
            try:
                inspects.append(backup_targets.docker_inspect_one(cid))
            except Exception as exc:
                print("读取容器 {} 信息失败: {}".format(cid, exc))
    elif kind != "volume":
        cid = target.get("container_id") or str(target.get("target_id") or "").split(":", 1)[-1]
        inspects.append(backup_targets.docker_inspect_one(cid))
    sources, skipped = backup_targets.plan_docker_backup(kind, inspects, compose_path)
    useful = [item for item in sources if _path_has_payload(item.get("path") or "")]
    if not useful:
        return False, "skip:没有文件可打包，已跳过", skipped, []
    meta_dir = archive_path + ".meta"
    try:
        os.makedirs(meta_dir, exist_ok=True)
        with open(os.path.join(meta_dir, "inspect.json"), "w", encoding="utf-8") as handle:
            json.dump(inspects, handle, ensure_ascii=False, indent=2)
        with open(os.path.join(meta_dir, "target.json"), "w", encoding="utf-8") as handle:
            json.dump({"name": name, "kind": kind, "path": compose_path}, handle, ensure_ascii=False)
        with tarfile.open(archive_path, "w:gz") as tar:
            tar.add(meta_dir, arcname="meta")
            for item in useful:
                path = item["path"]
                if not os.path.exists(path):
                    skipped.append(path + "（不存在）")
                    continue
                tar.add(path, arcname=item["arcname"], recursive=True)
                arcname = str(item.get("arcname") or "")
                if arcname.startswith("volumes/"):
                    packed_volumes.append(arcname.split("/", 1)[1])
        if not os.path.exists(archive_path) or os.path.getsize(archive_path) == 0:
            return False, "打包结果为空", skipped, []
        return True, "", skipped, packed_volumes
    except Exception as exc:
        return False, str(exc), skipped, []
    finally:
        if os.path.isdir(meta_dir):
            shutil.rmtree(meta_dir, ignore_errors=True)


def _safe_backup_name(name):
    """站点名 / 库名放进本地文件名时，去掉路径分隔符，避免写出 runtime 目录。"""
    text = str(name).replace("/", "_").replace("\\", "_").replace("\x00", "")
    text = text.replace("..", "_").strip()
    return text or "unknown"


def _format_bytes(size):
    size = float(size or 0)
    if size < 1024:
        return "{} B".format(int(size))
    for unit in ("KB", "MB", "GB", "TB"):
        size /= 1024.0
        if size < 1024 or unit == "TB":
            return "{} {}".format(round(size, 1), unit)
    return "{} TB".format(round(size, 1))


def _estimate_tree_bytes(path, ext_map, exclude_dirs):
    """按和压缩相同的排除规则估算将要写入 zip 的体积。"""
    ext_set = set()
    for item in ext_map or []:
        text = str(item).strip().lower().lstrip(".")
        if text:
            ext_set.add(text)
    skip_dirs = set(str(item).strip() for item in (exclude_dirs or []) if str(item).strip())
    if os.path.isfile(path) and not os.path.islink(path):
        return os.path.getsize(path)
    total = 0
    for root, dirs, files in os.walk(path, followlinks=False):
        dirs[:] = [name for name in dirs if name not in skip_dirs]
        for name in files:
            ext = os.path.splitext(name)[1].lstrip(".").lower()
            if ext in ext_set:
                continue
            file_path = os.path.join(root, name)
            if os.path.islink(file_path):
                continue
            try:
                total += os.path.getsize(file_path)
            except OSError:
                continue
    return total


def _disk_ready_for_zip(source, dest_file, ext_map, exclude_dirs):
    """压缩前确认存放 zip 的磁盘剩得下整份目录。"""
    import shutil
    need = _estimate_tree_bytes(source, ext_map, exclude_dirs)
    reserve = 64 * 1024 * 1024
    parent = os.path.dirname(dest_file) or "."
    if not os.path.isdir(parent):
        os.makedirs(parent, exist_ok=True)
    free = shutil.disk_usage(parent).free
    if free < need + reserve:
        return False, "磁盘剩余 {}，这份备份大约需要 {}，空间不够，已取消压缩".format(
            _format_bytes(free), _format_bytes(need + reserve)
        )
    return True, ""


def _only_from_argv(argv):
    kind = ""
    target = ""
    args = list(argv[1:])
    index = 0
    while index < len(args):
        item = args[index]
        if item == "--only" and index + 1 < len(args):
            kind = args[index + 1]
            index += 2
            continue
        if item == "--id" and index + 1 < len(args):
            target = args[index + 1]
            index += 2
            continue
        if item == "--path-b64" and index + 1 < len(args):
            import base64
            try:
                target = base64.b64decode(args[index + 1]).decode("utf-8")
            except Exception:
                target = ""
            index += 2
            continue
        index += 1
    if kind not in ("site", "path"):
        return "", ""
    return kind, target


def _inside_runtime(filename):
    root = os.path.normcase(os.path.abspath(runtime_path))
    path = os.path.abspath(os.path.join(runtime_path, filename))
    if os.path.normcase(os.path.commonpath([root, os.path.normcase(path)])) != root:
        raise ValueError("备份文件路径越界: {}".format(filename))
    return path

def ensure_folder_in_drive(backup_main, parent_file_id, folder_name, drive_id=None, access_token=None):
    """
    确保云盘中存在指定文件夹，返回其 file_id。
    会翻页查找同名目录；找不到才创建，并且不会自动改名。
    access_token 参数保留给旧调用，实际登录态在 ensure_drive_folder 里重新取。
    """
    file_id, err = backup_main.ensure_drive_folder(parent_file_id, folder_name, drive_id=drive_id)
    if not file_id:
        print("确保文件夹 {} 存在时出错: {}".format(folder_name, err))
        return None
    return file_id

def get_backup_folder_name(backup_main):
    """从配置中获取备份文件夹名称"""
    try:
        folder_name = backup_main._get_config_value('backup_folder', 'BTBackup')
        return folder_name if folder_name else 'BTBackup'
    except:
        return 'BTBackup'

def ensure_backup_folder(backup_main):
    """
    确保云盘中存在备份根目录，返回其 file_id
    在授权目录（folder_id）下创建备份文件夹（名称从配置读取）
    """
    backup_folder_name = get_backup_folder_name(backup_main)
    print("使用备份文件夹名称: {}".format(backup_folder_name))
    
    # 使用 _get_valid_token 自动刷新 token
    token_info, token_err = _get_valid_token(auto_refresh=True)
    if token_err or not token_info:
        print("无法获取 token 信息: {}".format(token_err.get("msg") if token_err else "token 为空"))
        return None
    
    if not token_info:
        print("无法获取 token 信息，请先登录")
        return None
    
    token_info, drive_err = backup_main._ensure_drive_info(token_info)
    if not token_info or (drive_err and not drive_err.get("status")):
        print("获取 drive 信息失败: {}".format(drive_err.get("msg") if drive_err else "未知错误"))
        return None

    drive_id = token_info.get("effective_drive_id") or token_info.get("default_drive_id")
    # 优先使用授权的 folder_id，如果没有则使用 root
    parent_file_id = token_info.get("folder_id") or "root"
    print("使用 drive_id: {}, parent_file_id: {}".format(drive_id, parent_file_id))

    file_id, err = backup_main.ensure_drive_folder(parent_file_id, backup_folder_name, drive_id=drive_id)
    if not file_id:
        print("创建备份目录失败: {}".format(err))
        return None
    print("备份目录 file_id: {}".format(file_id))
    return file_id

def main():
    """主函数：备份所有启用的站点，结束时发送汇总通知。"""
    only_kind, only_target = _only_from_argv(sys.argv)
    print("=" * 50)
    print("阿里云盘备份服务开始执行")
    if only_kind:
        print("本次只备份 {} {}".format(only_kind, only_target))
    print("=" * 50)

    ensure_runtime_dir()
    backup_main = aliyundrive_backup_main()
    try:
        _report_plugin_version()
    except Exception as exc:
        print("上报插件版本失败: {}".format(exc))
    notifier = WebhookNotifier.from_main(backup_main)
    try:
        _run_backup(backup_main, notifier, only_kind, only_target)
    except Exception as e:
        print("备份服务未捕获异常: {}".format(e))
        try:
            notifier.record("exception", "备份任务异常退出", str(e), "任务", "job")
        except Exception as notice_err:
            print("记录异常通知失败: {}".format(notice_err))
    finally:
        try:
            notifier.finish()
        except Exception as e:
            print("发送汇总通知失败: {}".format(e))
        cleanup_runtime_dir()


def _run_backup(backup_main, notifier, only_kind="", only_target=""):
    def note(level, title, content, target="", target_type=""):
        try:
            notifier.record(level, title, content, target, target_type)
        except Exception as e:
            print("记录通知失败: {}".format(e))

    # 获取备份根目录 file_id（在授权目录下创建 BTBackup 文件夹）
    print("正在确保备份根目录存在...")
    backup_root_id = ensure_backup_folder(backup_main)
    if not backup_root_id:
        print("无法获取或创建备份根目录，退出")
        print("提示：请确保已登录阿里云盘，并且授权目录有写入权限")
        note("exception", "备份任务无法开始", "无法获取或创建备份根目录，请确认已登录并且授权目录可写", "任务", "job")
        return
    
    print("备份根目录 file_id: {}".format(backup_root_id))
    
    # 获取配置信息
    ext_map_str = backup_main._get_config_value('ext_map', '')
    exclude_dirs_str = backup_main._get_config_value('exclude_dirs', '')
    try:
        site_keep = int(backup_main._get_config_value('site_keep', '10'))
    except (TypeError, ValueError):
        site_keep = 10
        note("exception", "站点保留数量配置无效", "site_keep 不是整数，本次按 10 处理", "任务", "job")
    try:
        db_keep = int(backup_main._get_config_value('db_keep', '10'))
    except (TypeError, ValueError):
        db_keep = 10
        note("exception", "数据库保留数量配置无效", "db_keep 不是整数，本次按 10 处理", "任务", "job")
    try:
        docker_keep = int(backup_main._get_config_value('docker_keep', '10'))
    except (TypeError, ValueError):
        docker_keep = 10
        note("exception", "Docker 保留数量配置无效", "docker_keep 不是整数，本次按 10 处理", "任务", "job")
    
    # 解析文件过滤配置
    ext_map = []
    if ext_map_str:
        ext_map = [line.strip() for line in ext_map_str.split('\n') if line.strip()]
    
    exclude_dirs = effective_exclude_dirs(exclude_dirs_str)
    
    print("文件过滤配置 - 排除扩展名: {}, 排除目录: {}".format(ext_map, exclude_dirs))
    print("备份数量限制 - 站点: {}, 数据库: {}".format(site_keep if site_keep > 0 else '不限制', db_keep if db_keep > 0 else '不限制'))
    
    # 获取 token 信息，用于后续创建子目录（自动刷新）
    token_info, token_err = _get_valid_token(auto_refresh=True)
    drive_id = None
    access_token = None
    if token_err or not token_info:
        print("无法获取 token 信息: {}".format(token_err.get("msg") if token_err else "token 为空"))
    else:
        token_info, _ = backup_main._ensure_drive_info(token_info)
        if token_info:
            drive_id = token_info.get("effective_drive_id") or token_info.get("default_drive_id")
            access_token = token_info.get("access_token")

    # 读取已启用备份的站点
    try:
        webs = backup_main.Db('web').select()
    except Exception as e:
        print("读取站点配置失败: {}".format(e))
        note("exception", "读取站点备份列表失败", str(e), "站点", "job")
        webs = []
    if isinstance(webs, str) or not isinstance(webs, list):
        print("读取站点配置失败: {}".format(webs))
        note("exception", "读取站点备份列表失败", str(webs), "站点", "job")
        webs = []

    if only_kind == "site":
        picked = []
        for web in webs:
            if str(web.get("sites_id")) == str(only_target):
                picked.append(web)
        if not picked and public is not None:
            try:
                site_id = int(only_target)
                site = public.M("sites").where("id=?", site_id).find()
            except Exception:
                site = None
            if isinstance(site, dict) and site.get("path"):
                picked.append({
                    "sites_id": site.get("id") or site_id,
                    "name": site.get("name") or str(site_id),
                    "path": site.get("path"),
                })
        webs = picked
        if not webs:
            note("failure", "站点备份失败", "没有找到要立即备份的站点", str(only_target), "site")
    elif only_kind:
        webs = []

    if webs:
        print("找到 {} 个需要备份的站点".format(len(webs)))

    # 遍历每个站点进行备份
    for web in webs:
        if not isinstance(web, dict):
            note("failure", "站点配置异常", "站点记录格式不正确，已跳过", "站点", "site")
            continue
        site_name = web.get('name', 'unknown')
        site_path = web.get('path', '')
        print("\n" + "=" * 50)
        print("开始备份站点: {}".format(site_name))
        print("站点路径: {}".format(site_path))

        if not os.path.exists(site_path):
            print("站点路径不存在，跳过")
            backup_main.add_log("备份网站", "站点 {} 路径不存在，跳过".format(site_name))
            note("failure", "站点备份失败", "站点路径不存在：{}".format(site_path), site_name, "site")
            continue

        try:
            # 压缩站点目录
            date_str = backup_main.get_time("%Y%m%d%H%M%S")
            safe_site = _safe_backup_name(site_name)
            zip_name = "{}_web_{}.zip".format(safe_site, date_str)
            zip_path = _inside_runtime(zip_name)
            print("正在压缩: {}".format(zip_name))
            print("压缩文件路径: {}".format(zip_path))
            disk_ok, disk_msg = _disk_ready_for_zip(site_path, zip_path, ext_map, exclude_dirs)
            if not disk_ok:
                print(disk_msg)
                backup_main.add_log("备份网站", "站点 {} {}".format(site_name, disk_msg))
                note("failure", "站点备份失败", disk_msg, site_name, "site")
                continue
            # 应用文件过滤配置
            is_zip = backup_main.Zip(site_path, zip_path, ext_map=ext_map, exclude_dirs=exclude_dirs)
            if not is_zip:
                reason = getattr(backup_main, "last_zip_error", "") or "压缩失败，请检查目录权限和磁盘空间"
                print(reason)
                backup_main.add_log("备份网站", "站点 {} {}".format(site_name, reason))
                note("failure", "站点备份失败", reason, site_name, "site")
                continue

            # 等待文件系统同步，最多重试 5 次
            file_exists = False
            for retry in range(5):
                if os.path.exists(zip_path):
                    # 再次确认文件大小不为 0
                    try:
                        file_size = os.path.getsize(zip_path)
                        if file_size > 0:
                            file_exists = True
                            break
                    except OSError:
                        pass
                if retry < 4:
                    time.sleep(0.5)  # 等待 0.5 秒后重试
            
            if not file_exists:
                print("压缩文件不存在或大小为 0，路径: {}".format(zip_path))
                print("请检查磁盘空间和文件系统权限")
                backup_main.add_log("备份网站", "站点 {} 压缩文件不存在或大小为 0".format(site_name))
                note("failure", "站点备份失败", "压缩文件不存在或大小为 0", site_name, "site")
                continue

            zip_size = os.path.getsize(zip_path)
            print("压缩完成，文件大小: {} MB".format(round(zip_size / 1024 / 1024, 2)))

            # 上传到云盘前再次确认文件存在
            if not os.path.exists(zip_path):
                print("错误：上传前检查发现压缩文件不存在: {}".format(zip_path))
                backup_main.add_log("备份网站", "站点 {} 上传前检查发现压缩文件不存在".format(site_name))
                note("failure", "站点备份失败", "上传前压缩文件消失", site_name, "site")
                continue
            
            # 确保站点备份子目录存在：BTBackup/site/网站名/
            site_folder_id = ensure_folder_in_drive(backup_main, backup_root_id, "site", drive_id, access_token)
            if not site_folder_id:
                print("无法创建 site 目录，使用根目录")
                note("warning", "站点目录创建失败", "无法创建 site 目录，本次改传到备份根目录", site_name, "site")
                site_folder_id = backup_root_id
            else:
                # 确保网站名目录存在
                site_name_folder_id = ensure_folder_in_drive(backup_main, site_folder_id, safe_site, drive_id, access_token)
                if not site_name_folder_id:
                    print("无法创建网站目录 {}，使用 site 目录".format(site_name))
                    note("warning", "站点目录创建失败", "无法创建网站子目录，本次改传到 site 目录", site_name, "site")
                    site_name_folder_id = site_folder_id
                else:
                    site_folder_id = site_name_folder_id
            
            # 上传到云盘
            print("正在上传到阿里云盘...")
            success, msg, result = backup_main.upload_file_to_drive(
                zip_path,
                parent_file_id=site_folder_id,
                file_name=zip_name
            )

            if success:
                print("上传成功: {}".format(zip_name))
                backup_main.add_log("备份网站", "成功上传站点 {} 到 {}".format(site_name, zip_name))
                note(
                    "success",
                    "站点备份成功",
                    "文件 {}，大小 {} MB".format(zip_name, round(zip_size / 1024 / 1024, 2)),
                    site_name,
                    "site",
                )
                
                if site_keep > 0:
                    try:
                        file_prefix = "{}_web_".format(safe_site)
                        deleted_count, cleanup_msg = backup_main.cleanup_old_backups(
                            site_folder_id, site_keep, file_prefix, drive_id
                        )
                        if deleted_count > 0:
                            print("清理旧备份: {}".format(cleanup_msg))
                            backup_main.add_log("备份网站", "站点 {} 清理了 {} 个旧备份".format(site_name, deleted_count))
                    except Exception as e:
                        print("清理旧备份失败: {}".format(e))
                        note("warning", "清理旧备份失败", str(e), site_name, "site")
                
                # 上传成功后删除本地压缩文件
                try:
                    if os.path.exists(zip_path):
                        os.remove(zip_path)
                        print("已删除本地压缩文件: {}".format(zip_name))
                except Exception as e:
                    print("删除本地压缩文件失败: {} (文件路径: {})".format(e, zip_path))
                    note("warning", "删除本地压缩包失败", str(e), site_name, "site")
            else:
                print("上传失败: {}".format(msg))
                backup_main.add_log("备份网站", "站点 {} 上传失败: {}".format(site_name, msg))
                print("上传失败，保留本地压缩文件以便排查: {}".format(zip_path))
                note("failure", "站点备份失败", "上传失败：{}".format(msg), site_name, "site")

        except Exception as e:
            print("备份站点 {} 时发生异常: {}".format(site_name, e))
            backup_main.add_log("备份网站", "站点 {} 备份异常: {}".format(site_name, str(e)))
            note("exception", "站点备份异常", str(e), site_name, "site")

    # 读取已启用备份的数据库
    try:
        databases = backup_main.Db('database').select()
    except Exception as e:
        print("读取数据库配置失败: {}".format(e))
        note("exception", "读取数据库备份列表失败", str(e), "数据库", "job")
        databases = []
    if isinstance(databases, str) or not isinstance(databases, list):
        print("读取数据库配置失败: {}".format(databases))
        note("exception", "读取数据库备份列表失败", str(databases), "数据库", "job")
        databases = []
    if only_kind:
        databases = []

    if databases:
        print("\n" + "=" * 50)
        print("找到 {} 个需要备份的数据库".format(len(databases)))
        
        # 获取 MySQL 配置
        port_conf = backup_main.Db('conf').where('key=?', 'port').find()
        mysql_root_conf = backup_main.Db('conf').where('key=?', 'mysql_root').find()
        
        port = port_conf.get('val') if port_conf and isinstance(port_conf, dict) else '3306'
        mysql_root = mysql_root_conf.get('val') if mysql_root_conf and isinstance(mysql_root_conf, dict) else ''
        for db in databases:
                if not isinstance(db, dict):
                    note("failure", "数据库配置异常", "数据库记录格式不正确，已跳过", "数据库", "database")
                    continue
                db_name = db.get('name', 'unknown')
                print("\n" + "=" * 50)
                print("开始备份数据库: {}".format(db_name))
                
                try:
                    panel_row = _load_panel_database(db.get("databases_id"), db_name)
                    engine = backup_targets.normalize_db_type(panel_row.get("type") or panel_row.get("db_type"))
                    print("数据库类型: {}".format(engine))
                    if engine == "unknown":
                        shown = panel_row.get("type") or "空"
                        backup_main.add_log("备份数据库", "数据库 {} 类型 {} 暂不支持".format(db_name, shown))
                        note("failure", "数据库备份失败", "暂不支持的数据库类型：{}".format(shown), db_name, "database")
                        continue
                    if engine == "mysql" and not mysql_root:
                        backup_main.add_log("备份数据库", "数据库 {} 缺少 MySQL root 密码".format(db_name))
                        note("failure", "数据库备份失败", "MySQL/MariaDB 需要先在数据库页配置 root 密码", db_name, "database")
                        continue
                    date_str = backup_main.get_time("%Y%m%d%H%M%S")
                    safe_db = _safe_backup_name(db_name)
                    pure_name = "{}_{}_{}".format(safe_db, engine, date_str)
                    suffix = ".sql"
                    if engine == "mongo":
                        suffix = ".archive"
                    elif engine == "redis":
                        suffix = ".rdb"
                    elif engine == "sqlite":
                        suffix = ".db"
                    dump_file = _inside_runtime(pure_name + suffix)
                    zip_file = _inside_runtime(pure_name + ".zip")
                    
                    print("正在导出数据库: {}".format(db_name))
                    ok_dump, dump_err = dump_database_engine(engine, panel_row, port, mysql_root, dump_file)
                    if not ok_dump:
                        print("数据库导出失败: {}".format(dump_err))
                        backup_main.add_log("备份数据库", "数据库 {} 导出失败: {}".format(db_name, dump_err))
                        note("failure", "数据库备份失败", "导出失败：{}".format(dump_err), db_name, "database")
                        try:
                            if os.path.exists(dump_file):
                                os.remove(dump_file)
                        except OSError:
                            pass
                        continue
                    
                    if not os.path.exists(dump_file) or os.path.getsize(dump_file) == 0:
                        print("数据库导出文件不存在或大小为 0")
                        backup_main.add_log("备份数据库", "数据库 {} 导出文件无效".format(db_name))
                        note("failure", "数据库备份失败", "导出文件不存在或大小为 0", db_name, "database")
                        continue
                    
                    sql_size = os.path.getsize(dump_file)
                    print("数据库导出完成，文件大小: {} MB".format(round(sql_size / 1024 / 1024, 2)))
                    
                    # 压缩 SQL 文件
                    print("正在压缩数据库文件...")
                    import zipfile
                    with zipfile.ZipFile(zip_file, 'w', zipfile.ZIP_DEFLATED, allowZip64=True) as zipf:
                        zipf.write(dump_file, os.path.basename(dump_file))
                    
                    if not os.path.exists(zip_file):
                        print("压缩文件创建失败")
                        backup_main.add_log("备份数据库", "数据库 {} 压缩失败".format(db_name))
                        note("failure", "数据库备份失败", "压缩 SQL 文件失败", db_name, "database")
                        # 清理 SQL 文件
                        try:
                            os.remove(dump_file)
                        except:
                            pass
                        continue
                    
                    zip_size = os.path.getsize(zip_file)
                    print("压缩完成，文件大小: {} MB".format(round(zip_size / 1024 / 1024, 2)))
                    
                    # 确保数据库备份子目录存在：BTBackup/database/数据库名/
                    database_folder_id = ensure_folder_in_drive(backup_main, backup_root_id, "database", drive_id, access_token)
                    if not database_folder_id:
                        print("无法创建 database 目录，使用根目录")
                        note("warning", "数据库目录创建失败", "无法创建 database 目录，本次改传到备份根目录", db_name, "database")
                        database_folder_id = backup_root_id
                    else:
                        # 确保数据库名目录存在
                        db_name_folder_id = ensure_folder_in_drive(backup_main, database_folder_id, safe_db, drive_id, access_token)
                        if not db_name_folder_id:
                            print("无法创建数据库目录 {}，使用 database 目录".format(db_name))
                            note("warning", "数据库目录创建失败", "无法创建数据库子目录，本次改传到 database 目录", db_name, "database")
                            db_name_folder_id = database_folder_id
                        else:
                            database_folder_id = db_name_folder_id
                    
                    # 上传到云盘
                    zip_name = pure_name + ".zip"
                    print("正在上传到阿里云盘...")
                    success, msg, result = backup_main.upload_file_to_drive(
                        zip_file,
                        parent_file_id=database_folder_id,
                        file_name=zip_name
                    )
                    
                    if success:
                        print("上传成功: {}".format(zip_name))
                        backup_main.add_log("备份数据库", "成功上传数据库 {} 到 {}".format(db_name, zip_name))
                        note(
                            "success",
                            "数据库备份成功",
                            "文件 {}，大小 {} MB".format(zip_name, round(zip_size / 1024 / 1024, 2)),
                            db_name,
                            "database",
                        )
                        
                        if db_keep > 0:
                            try:
                                file_prefix = "{}_".format(safe_db)
                                deleted_count, cleanup_msg = backup_main.cleanup_old_backups(
                                    database_folder_id, db_keep, file_prefix, drive_id
                                )
                                if deleted_count > 0:
                                    print("清理旧备份: {}".format(cleanup_msg))
                                    backup_main.add_log("备份数据库", "数据库 {} 清理了 {} 个旧备份".format(db_name, deleted_count))
                            except Exception as e:
                                print("清理旧备份失败: {}".format(e))
                                note("warning", "清理旧备份失败", str(e), db_name, "database")
                    else:
                        print("上传失败: {}".format(msg))
                        backup_main.add_log("备份数据库", "数据库 {} 上传失败: {}".format(db_name, msg))
                        print("上传失败，保留本地压缩文件以便排查: {}".format(zip_file))
                        note("failure", "数据库备份失败", "上传失败：{}".format(msg), db_name, "database")
                    
                    # 清理本地文件
                    try:
                        if os.path.exists(dump_file):
                            os.remove(dump_file)
                        if success and os.path.exists(zip_file):
                            os.remove(zip_file)
                            print("已删除本地备份文件")
                    except Exception as e:
                        print("删除本地文件失败: {}".format(e))
                        note("warning", "删除本地备份文件失败", str(e), db_name, "database")
                        
                except Exception as e:
                    print("备份数据库 {} 时发生异常: {}".format(db_name, e))
                    backup_main.add_log("备份数据库", "数据库 {} 备份异常: {}".format(db_name, str(e)))
                    note("exception", "数据库备份异常", str(e), db_name, "database")
    else:
        print("没有启用的数据库备份任务")

    try:
        dockers = backup_main.Db("docker").select()
    except Exception as e:
        print("读取 Docker 配置失败: {}".format(e))
        note("exception", "读取 Docker 备份列表失败", str(e), "Docker", "job")
        dockers = []
    if isinstance(dockers, str) or not isinstance(dockers, list):
        if dockers:
            note("exception", "读取 Docker 备份列表失败", str(dockers), "Docker", "job")
        dockers = []
    if only_kind:
        dockers = []
    enabled_compose = set()
    for item in dockers:
        if isinstance(item, dict) and item.get("kind") == "compose" and item.get("name"):
            enabled_compose.add(item.get("name"))
    if dockers:
        print("\n找到 {} 个需要备份的 Docker 目标".format(len(dockers)))
    kind_order = {"compose": 0, "container": 1, "volume": 2}
    dockers.sort(key=lambda row: kind_order.get(row.get("kind") if isinstance(row, dict) else "", 9))
    covered_volumes = {}
    for item in dockers:
        if not isinstance(item, dict):
            continue
        target_name = item.get("name") or "docker"
        kind = item.get("kind") or "container"
        print("\n开始备份 Docker {} {}".format(kind, target_name))
        try:
            if kind == "container":
                owner = backup_targets.compose_project_of_name(target_name, enabled_compose)
                if owner:
                    print("容器 {} 属于已启用的编排 {}，跳过单独备份".format(target_name, owner))
                    backup_main.add_log("备份Docker", "容器 {} 已包含在编排 {}，跳过".format(target_name, owner))
                    continue
                cid = str(item.get("target_id") or "").split(":", 1)[-1]
                try:
                    info = backup_targets.docker_inspect_one(cid)
                except Exception as exc:
                    found = backup_targets.find_container_by_name(target_name)
                    if not found:
                        note("failure", "Docker 备份失败", "容器已不存在，旧编号 {}：{}".format(cid[:12], exc), target_name, "docker")
                        continue
                    print("容器 {} 已重建，改用新编号 {}".format(target_name, found.get("container_id")))
                    backup_main._retarget_container(item.get("target_id"), found.get("target_id"), target_name, item.get("path") or "")
                    item["target_id"] = found.get("target_id")
                    item["container_id"] = found.get("container_id")
                    cid = found.get("container_id")
                    try:
                        info = backup_targets.docker_inspect_one(cid)
                    except Exception as again:
                        note("failure", "Docker 备份失败", "读取容器信息失败：{}".format(again), target_name, "docker")
                        continue
                labels = (info.get("Config") or {}).get("Labels") or {}
                project = labels.get("com.docker.compose.project") or ""
                if project and project in enabled_compose:
                    print("容器 {} 属于已启用的编排 {}，跳过单独备份".format(target_name, project))
                    continue
            show_name = target_name
            if backup_targets.is_anonymous_volume(target_name):
                show_name = "anon_" + target_name[:12]
            if kind == "volume" and target_name in covered_volumes:
                owner = covered_volumes[target_name]
                print("存储卷 {} 的数据已经打进{}，跳过单独上传".format(show_name, owner))
                backup_main.add_log("备份Docker", "存储卷 {} 已包含在{}，跳过".format(show_name, owner))
                continue
            date_str = backup_main.get_time("%Y%m%d%H%M%S")
            safe_name = _safe_backup_name(show_name)
            archive_name = "{}_{}_{}.tar.gz".format(safe_name, kind, date_str)
            archive_path = _inside_runtime(archive_name)
            ok_pack, pack_err, skipped, packed_volumes = archive_docker_target(item, archive_path)
            if skipped:
                print("Docker 备份跳过的路径: {}".format("；".join(skipped[:8])))
            if not ok_pack and str(pack_err).startswith("skip:"):
                reason = str(pack_err).split(":", 1)[-1]
                print("跳过 {}：{}".format(target_name, reason))
                backup_main.add_log("备份Docker", "{} {} {}".format(kind, show_name, reason))
                notifier.warnings.append({
                    "level": "warning",
                    "title": "跳过空备份",
                    "content": reason,
                    "target": show_name,
                    "target_type": "docker",
                })
                try:
                    if os.path.exists(archive_path):
                        os.remove(archive_path)
                except OSError:
                    pass
                continue
            if not ok_pack:
                backup_main.add_log("备份Docker", "{} {} 打包失败: {}".format(kind, target_name, pack_err))
                note("failure", "Docker 备份失败", pack_err, target_name, "docker")
                continue
            archive_size = os.path.getsize(archive_path)
            print("Docker 打包完成，大小 {}".format(_format_bytes(archive_size)))
            docker_root = ensure_folder_in_drive(backup_main, backup_root_id, "docker", drive_id, access_token)
            if not docker_root:
                note("warning", "Docker 目录创建失败", "无法创建 docker 目录，本次改传到备份根目录", target_name, "docker")
                docker_root = backup_root_id
            else:
                name_folder = ensure_folder_in_drive(backup_main, docker_root, safe_name, drive_id, access_token)
                if name_folder:
                    docker_root = name_folder
                else:
                    note("warning", "Docker 目录创建失败", "无法创建项目子目录，本次改传到 docker 目录", target_name, "docker")
            success, msg, _result = backup_main.upload_file_to_drive(
                archive_path, parent_file_id=docker_root, file_name=archive_name
            )
            if success:
                backup_main.add_log("备份Docker", "成功上传 {} {}".format(kind, target_name))
                _remember_packed_volumes(covered_volumes, packed_volumes, kind, show_name)
                note(
                    "success",
                    "Docker 备份成功",
                    "文件 {}，大小 {}".format(archive_name, _format_bytes(archive_size)),
                    show_name,
                    "docker",
                )
                if docker_keep > 0:
                    try:
                        deleted_count, cleanup_msg = backup_main.cleanup_old_backups(
                            docker_root, docker_keep, "{}_".format(safe_name), drive_id
                        )
                        if deleted_count > 0:
                            print("清理旧 Docker 备份: {}".format(cleanup_msg))
                    except Exception as exc:
                        note("warning", "清理旧备份失败", str(exc), target_name, "docker")
                try:
                    os.remove(archive_path)
                except OSError as exc:
                    note("warning", "删除本地 Docker 备份失败", str(exc), target_name, "docker")
            else:
                print("Docker 上传失败，保留本地包: {}".format(archive_path))
                backup_main.add_log("备份Docker", "{} {} 上传失败: {}".format(kind, target_name, msg))
                note("failure", "Docker 备份失败", "上传失败：{}".format(msg), target_name, "docker")
        except Exception as exc:
            print("备份 Docker {} 异常: {}".format(target_name, exc))
            backup_main.add_log("备份Docker", "{} 备份异常: {}".format(target_name, exc))
            note("exception", "Docker 备份异常", str(exc), target_name, "docker")

    try:
        path_rows = backup_main.Db("path").select()
    except Exception as exc:
        print("读取目录备份失败: {}".format(exc))
        note("exception", "读取目录备份列表失败", str(exc), "目录", "job")
        path_rows = []
    if isinstance(path_rows, str) or not isinstance(path_rows, list):
        if path_rows:
            note("exception", "读取目录备份列表失败", str(path_rows), "目录", "job")
        path_rows = []
    if only_kind == "path":
        wanted = os.path.realpath(only_target) if only_target else ""
        picked = []
        for item in path_rows:
            if not isinstance(item, dict):
                continue
            current = str(item.get("path") or "")
            try:
                same = os.path.realpath(current) == wanted
            except Exception:
                same = current == only_target
            if same:
                picked.append(item)
        path_rows = picked
        if not path_rows:
            note("failure", "目录备份失败", "没有找到要立即备份的目录", only_target or "目录", "path")
    elif only_kind:
        path_rows = []
    if path_rows:
        print("\n" + "=" * 50)
        print("找到 {} 个需要备份的目录".format(len(path_rows)))
        server_ip = _server_ip()
        for item in path_rows:
            if not isinstance(item, dict):
                note("failure", "目录备份配置异常", "目录记录格式不正确，已跳过", "目录", "path")
                continue
            dir_path = str(item.get("path") or "").strip()
            dir_name = str(item.get("name") or "").strip() or "dir"
            print("\n开始备份目录: {}".format(dir_path))
            try:
                if backup_targets is None:
                    note("failure", "目录备份失败", "缺少 backup_targets 模块", dir_name, "path")
                    continue
                ok_dir, checked = backup_targets.normalize_backup_dir(dir_path)
                if not ok_dir or not os.path.isdir(checked):
                    backup_main.add_log("备份目录", "目录 {} 不可用: {}".format(dir_path, checked))
                    note("failure", "目录备份失败", checked if not ok_dir else "目录不存在", dir_path, "path")
                    continue
                cloud_name = backup_targets.backup_dir_cloud_name(server_ip, checked)
                date_str = backup_main.get_time("%Y%m%d%H%M%S")
                safe_cloud = _safe_backup_name(cloud_name)
                zip_name = "{}_{}.zip".format(safe_cloud, date_str)
                zip_path = _inside_runtime(zip_name)
                print("正在压缩目录: {}".format(checked))
                disk_ok, disk_msg = _disk_ready_for_zip(checked, zip_path, ext_map, exclude_dirs)
                if not disk_ok:
                    print(disk_msg)
                    backup_main.add_log("备份目录", "{} {}".format(checked, disk_msg))
                    note("failure", "目录备份失败", disk_msg, checked, "path")
                    continue
                is_zip = backup_main.Zip(checked, zip_path, ext_map=ext_map, exclude_dirs=exclude_dirs)
                if not is_zip or not os.path.exists(zip_path) or os.path.getsize(zip_path) == 0:
                    reason = getattr(backup_main, "last_zip_error", "") or "压缩失败，请检查目录权限和磁盘空间"
                    backup_main.add_log("备份目录", "{} {}".format(checked, reason))
                    note("failure", "目录备份失败", reason, checked, "path")
                    continue
                zip_size = os.path.getsize(zip_path)
                path_root = ensure_folder_in_drive(backup_main, backup_root_id, "path", drive_id, access_token)
                if not path_root:
                    note("warning", "目录备份文件夹创建失败", "无法创建 path 目录，本次改传到备份根目录", checked, "path")
                    path_root = backup_root_id
                else:
                    name_folder = ensure_folder_in_drive(backup_main, path_root, cloud_name, drive_id, access_token)
                    if name_folder:
                        path_root = name_folder
                    else:
                        note("warning", "目录备份文件夹创建失败", "无法创建 {}，本次改传到 path 目录".format(cloud_name), checked, "path")
                success, msg, _result = backup_main.upload_file_to_drive(
                    zip_path, parent_file_id=path_root, file_name=zip_name
                )
                if success:
                    backup_main.add_log("备份目录", "成功上传 {} 到 {}".format(checked, cloud_name))
                    note(
                        "success",
                        "目录备份成功",
                        "云盘目录 {}，文件 {}，大小 {} MB".format(cloud_name, zip_name, round(zip_size / 1024 / 1024, 2)),
                        checked,
                        "path",
                    )
                    if site_keep > 0:
                        try:
                            deleted_count, cleanup_msg = backup_main.cleanup_old_backups(
                                path_root, site_keep, "{}_".format(safe_cloud), drive_id
                            )
                            if deleted_count > 0:
                                print("清理旧目录备份: {}".format(cleanup_msg))
                        except Exception as exc:
                            note("warning", "清理旧备份失败", str(exc), checked, "path")
                    try:
                        os.remove(zip_path)
                    except OSError as exc:
                        note("warning", "删除本地目录备份失败", str(exc), checked, "path")
                else:
                    print("目录上传失败，保留本地包: {}".format(zip_path))
                    backup_main.add_log("备份目录", "{} 上传失败: {}".format(checked, msg))
                    note("failure", "目录备份失败", "上传失败：{}".format(msg), checked, "path")
            except Exception as exc:
                print("备份目录 {} 异常: {}".format(dir_path, exc))
                backup_main.add_log("备份目录", "{} 备份异常: {}".format(dir_path, exc))
                note("exception", "目录备份异常", str(exc), dir_path, "path")

    print("\n" + "=" * 50)
    print("备份服务执行完成")
    print("=" * 50)


if __name__ == '__main__':
    main()

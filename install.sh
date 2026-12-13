#!/bin/bash
PATH=/www/server/panel/pyenv/bin:/bin:/sbin:/usr/bin:/usr/sbin:/usr/local/bin:/usr/local/sbin:~/bin
export PATH

# 插件安装目录。登录和备份配置不放在这里。
install_path=/www/server/panel/plugin/aliyundrive_backup
persist_path=/www/server/panel/data/aliyundrive_backup

# 覆盖安装或卸载前，先把还留在插件目录里的状态拷出去。
keep_state()
{
    mkdir -p "$persist_path"
    chmod 700 "$persist_path" 2>/dev/null || true
    for f in token.json server_id.json aliyundrive_backup.db; do
        if [ -s "$install_path/$f" ]; then
            if [ ! -s "$persist_path/$f" ] || [ "$install_path/$f" -nt "$persist_path/$f" ]; then
                cp -a "$install_path/$f" "$persist_path/$f"
            fi
        fi
    done
}

publish_icon()
{
    src="$install_path/icon.png"
    dst="/www/server/panel/BTPanel/static/img/soft_ico/ico-aliyundrive_backup.png"
    if [ -f "$src" ]; then
        cp -f "$src" "$dst" 2>/dev/null || true
    fi
}

# 安装
Install()
{
    keep_state
    publish_icon
    echo '正在安装阿里云盘备份插件...'
    echo '================================================'
    echo '阿里云盘备份插件安装完成'
}

# 卸载只删除程序目录，不删除登录和备份配置。
Uninstall()
{
    keep_state
    rm -rf "$install_path"
}

# 操作判断
if [ "${1}" == 'install' ];then
    Install
elif [ "${1}" == 'uninstall' ];then
    Uninstall
else
    echo 'Error!';
fi

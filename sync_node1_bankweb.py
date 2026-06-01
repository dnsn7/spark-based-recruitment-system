import os, sys, hashlib, posixpath
sys.path.insert(0, r"d:\\LYB\\spark代码查看\\.pydeps")
import paramiko

host = "192.168.88.161"
user = "root"
pwd = "123456"
local_file = r"d:\\LYB\\spark代码查看\\projects\\test-app\\bankweb.html"
remote_files = [
    "/spark\u9879\u76ee/projects/test-app/bankweb.html",
    "/spark\u4ee3\u7801\u67e5\u770b/projects/test-app/bankweb.html",
]
project_roots = [
    "/spark\u9879\u76ee/projects/test-app",
    "/spark\u4ee3\u7801\u67e5\u770b/projects/test-app",
]

if not os.path.exists(local_file):
    raise SystemExit("local file not found")
with open(local_file, "rb") as f:
    local_bytes = f.read()
local_md5 = hashlib.md5(local_bytes).hexdigest()
print("[LOCAL] md5=", local_md5, "size=", len(local_bytes))

ssh = paramiko.SSHClient()
ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
ssh.connect(hostname=host, username=user, password=pwd, timeout=15)
sftp = ssh.open_sftp()

updated = []
for rf in remote_files:
    rd = posixpath.dirname(rf)
    try:
        sftp.stat(rd)
    except Exception:
        print("[SKIP] dir not found", rd)
        continue

    try:
        sftp.remove(rf)
        print("[DEL]", rf)
    except FileNotFoundError:
        print("[DEL] not found", rf)
    except Exception as e:
        print("[DEL] warn", rf, e)

    with sftp.file(rf, "wb") as f:
        f.write(local_bytes)

    with sftp.file(rf, "rb") as f:
        remote_bytes = f.read()
    remote_md5 = hashlib.md5(remote_bytes).hexdigest()
    if remote_md5 != local_md5:
        raise SystemExit("md5 mismatch: " + rf)
    print("[OK] uploaded", rf)
    updated.append(rf)

for root in project_roots:
    cmd = f"cd {root} 2>/dev/null && ./stop-frontend.sh >/dev/null 2>&1 || true; cd {root} 2>/dev/null && ./start-frontend.sh"
    stdin, stdout, stderr = ssh.exec_command(cmd)
    out = stdout.read().decode("utf-8", "ignore")
    err = stderr.read().decode("utf-8", "ignore")
    if "页面地址" in out or "前端静态服务已启动" in out:
        print("[RESTART]", root)
        print(out)
        break

sftp.close()
ssh.close()

if not updated:
    raise SystemExit("no remote file updated")
print("[DONE]")

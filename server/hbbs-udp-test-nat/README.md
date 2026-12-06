# 为 hbbs 增加 UDP NAT 端口探测响应

这个补丁针对原版 `rustdesk-server` **1.1.16**。该版本的 UDP 接收循环会处理设备注册等消息，但不会响应 `TestNatRequest`；TCP 处理逻辑已有同等响应。补丁只在 UDP handler 中增加此请求的响应，返回 hbbs 实际观察到的客户端公网源端口，并与 TCP 实现一样，在客户端序列号过旧时附带配置更新。

这使本仓库客户端的 UDP NAT 探测能取得 UDP socket 对应的映射端口。KCP 是客户端之间在 UDP 打洞成功后使用的传输方式；hbbs 不需要实现 KCP。

## 在 VPS 上构建

以下步骤适用于从源码运行 hbbs 的 Linux VPS。若服务端不是 1.1.16，先不要直接应用补丁：需按实际版本检查 `src/rendezvous_server.rs` 的 `handle_udp` 实现并调整补丁。

在本仓库根目录执行，把补丁文件复制到 VPS：

```bash
scp server/hbbs-udp-test-nat/0001-respond-to-udp-test-nat.patch USER@VPS_HOST:/tmp/
```

SSH 登录 VPS 后，在已安装 Rust/Cargo 和 RustDesk Server 构建依赖的前提下执行：

```bash
git clone --branch 1.1.16 --depth 1 --recurse-submodules \
  https://github.com/rustdesk/rustdesk-server.git /tmp/rustdesk-server-udp-nat
cd /tmp/rustdesk-server-udp-nat
git apply --check /tmp/0001-respond-to-udp-test-nat.patch
git apply /tmp/0001-respond-to-udp-test-nat.patch
git diff --check
cargo build --release --bin hbbs
```

构建产物是 `target/release/hbbs`。若 `git apply --check` 失败，请停止操作，不要强行套用；它通常表示源码版本或对应代码结构不同。

## 替换运行中的 hbbs

先确认实际 systemd 单元、可执行文件路径、启动参数和工作目录：

```bash
sudo systemctl cat hbbs
```

替换时只替换 hbbs 可执行文件，保留原来的启动参数、工作目录、服务器密钥、数据库和其它配置。先备份现有二进制，再停止服务、安装新二进制并启动服务；下面的路径和单元名要按 `systemctl cat` 的实际结果调整：

```bash
sudo systemctl stop hbbs
sudo cp /实际路径/hbbs /实际路径/hbbs.before-udp-test-nat
sudo install -m 755 /tmp/rustdesk-server-udp-nat/target/release/hbbs /实际路径/hbbs
sudo systemctl start hbbs
sudo systemctl status hbbs --no-pager
```

同时确认 VPS 防火墙和云平台安全组允许 **UDP 21116**（或你的 hbbs 自定义端口）。该端口原本就用于 RustDesk UDP 通信；无需另开 KCP 服务端口。

## 验证

确认服务监听 UDP 端口：

```bash
sudo ss -lunp | grep 21116
```

随后从修改版客户端发起连接，检查客户端日志中的 `UDP NAT test ... port=... success=true`，其中 `port` 应大于 0。这个结果只证明 UDP 探测响应及端口观测成功；UDP 打洞和 KCP 是否最终可用仍取决于两端 NAT 与网络策略。

若回滚，停止 hbbs 后把备份二进制复制回原路径，再启动原服务即可。

# 新机器加入路由指南

目标：一台已装好 Hermes 的机器加入单 bot 路由，具备掉线自恢复。
不需要新建 bot、不需要在本机配置 Telegram token，Telegram 只在路由上。

**身份标识模式**：每台机器只有一个永久身份（自生成密钥），本地连接器副本
每台完全一致，编号/组别/昵称只在路由侧映射保存，本地不存编号。连接器
首次启动自动向路由申请加入，机主在 Telegram 点按钮批准并选组，路由分配
编号；之后调整排序只改路由侧映射，机器不用改任何东西。

## 0. 先备份记忆（重要）

把 Hermes 的 `MEMORY.md`、`USER.md` 复制到带日期的备份目录并校验一致。
组内共享中央记忆，首次连接可能同步中央版本覆盖本机记忆，备份必须可恢复。

## 1. Hermes 本体

- Hermes 已安装并能正常对话（含可用的模型端点）。本项目不包含
  Hermes 本体；没有 Hermes 的机器先按 Hermes 自己的文档装好。
- `config.yaml` 中关闭本机 Telegram、开启 api_server 并只听回环：

  ```yaml
  platforms:
    telegram:
      enabled: false
    api_server:
      enabled: true
      extra:
        host: "127.0.0.1"
        port: 8642
  ```

- `API_SERVER_KEY` 生成后放在 Hermes 的 `.env`（权限 600），
  如 `openssl rand -hex 24`；连接器通过 `HERMES_ENV` 读取。
  改完重启 Hermes gateway。
- gateway 以 systemd unit 或等价方式常驻，崩溃自动重启。
- 验收：gateway active，8642 只在回环监听，带 key 请求 `/v1/models`
  返回 200、不带返回 401。

## 2. 连接器

1. 把仓库的 `connector/connector.py` 放到本机统一目录
   （如 `~/hermes-router/connector/connector.py`），每台结构完全一致，
   不带编号后缀。之后连接器更新由路由自动下发，无需手动替换。
2. 语音转写为可选依赖：需要时在虚拟环境里安装 `faster-whisper`
   （首次转写自动下载模型）；不装则语音消息会提示改发文字。
3. 同目录建 `.env`（权限 600，密钥不进聊天/文档/git），参考
   `connector/.env.example`：

   ```ini
   ROUTER_HOST=router.example.com
   ROUTER_PORT=26511
   FARM_NAME=<可选，你的名字>
   DESIRED_GROUP=<可选，期望组，最终以机主批准为准>
   # FARM_KEY 不要填，首次启动自生成并写回；这是机器的永久身份，
   # 不要删除或更换，编号/组别本地不存，只在路由侧映射
   ROUTER_CERT_SHA256=<路由启动日志打印的证书指纹>
   HERMES_API_URL=http://127.0.0.1:8642/v1
   HERMES_ENV=/path/to/hermes/.env
   HERMES_HOME=/path/to/hermes
   REPORT_PORT=18790
   ```

4. 用 systemd unit 常驻连接器，模板见
   `connector/hermes-connector.service.example`，把路径改成本机实际路径
   后安装；`connector/report.sh` 一并放到连接器目录：

   ```bash
   sudo cp hermes-connector.service /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl enable --now hermes-connector
   journalctl -u hermes-connector -f
   ```

   出站需要走 HTTP CONNECT 代理时，在 unit 里设置
   `http_proxy`/`https_proxy` 环境变量，连接器已支持。
   路由主机需能被本机访问到 WSS 端口（默认 26511），
   连不上先查防火墙/安全组/端口映射与证书指纹是否一致。

## 3. 保活

只靠 systemd 的 `Restart=always` 不够：宿主机重置可能清掉 unit。
建议加一个每分钟运行的脚本看门狗，同时检查 gateway 与 connector
两个 unit、Hermes `/health`、连接器汇报端口和 `.env` 是否存在，
按失败项定向恢复（重装 unit、重启服务），健康时静默；
脚本恢复失败再通知机主，同一异常通知做节流。

连接器还提供本机状态口 `GET http://127.0.0.1:18790/status`，
可查与路由的端到端连通性（最近一帧距今秒数），看门狗可据此判断
半开连接并重启连接器。

## 4. 定时任务汇报

定时任务不要直发 Telegram，改走连接器本机端口：

```bash
curl -s -X POST http://127.0.0.1:18790/report \
  -H 'Content-Type: application/json' \
  -d '{"task":"任务名","level":"ok|warn|fail","body":"汇报正文"}'
# 或用 connector/report.sh <任务名> <ok|warn|fail> <正文>
```

fail/warn 立即转发机主，ok 按配置时间每日汇总。

## 5. 验收（逐项实测，不要只报“已启动”）

- [ ] 记忆备份位置已记录并校验一致
- [ ] gateway 与 connector 均 active 且 enabled，`/health` 正常
- [ ] 机主在 Telegram 批准加入后，连接器日志出现 `connected as <编号> group=<组>`
- [ ] 重启连接器服务后自动重连
- [ ] 发一条 warn 测试汇报，机主 Telegram 立即收到且带来源标记
- [ ] 机主在 Telegram 发 `/list` 能看到本机在线，指定本机发消息能收到回复

## 寻址方式（给机主）

- 临时指定：`@<组名>-<代号> 内容` 或 `@<组名> <代号> 内容`
- 切换当前机器：菜单按钮，或 `/muse <代号或昵称>`（组名按实际配置）
- 群发 `/broadcast 内容`；会话室 `/room <机器1> <机器2> <话题>`
- 引用回复某条消息，自动转给发那条消息的机器

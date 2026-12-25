# hermes-router

**中文** | [English](README.en.md)

[![CI](https://github.com/xd88dx/hermes-router/actions/workflows/ci.yml/badge.svg)](https://github.com/xd88dx/hermes-router/actions/workflows/ci.yml)

单个 Telegram bot 路由多台 Hermes Agent：WSS 连接器、分组中央记忆、菜单操作、直连模式与离线队列，支持 Docker 部署路由端。

路由独占一个 Telegram bot，各台 Hermes 机器上的连接器主动向外经 WSS 连接路由，连接器调用本机 Hermes 的 api_server 完成对话。机器按组组织，同组共享一份存在路由侧的中央记忆（组大脑）：在线成员即时同步，离线成员上线自动同步。机主只和一个 bot 对话，用菜单按钮或命令在多台机器之间切换、群发、开会话室；需要时可把 bot 临时或永久直连给某一台机器的原生 Telegram。

```
Telegram bot ── 路由（router.py，WSS 26511）
                  ├── 连接器 ── Hermes api_server（机器 A）
                  ├── 连接器 ── Hermes api_server（机器 B）
                  └── 连接器 ── Hermes api_server（机器 C）
```

## 特性

- **单 bot 多机器**：菜单按钮操作机器、组、中央记忆、模型、会话、汇报、群发、会话室；命令与菜单一一对应
- **分组中央记忆**：每组一份中央 `MEMORY.md`/`USER.md` 存在路由侧，版本与哈希校验同步，冲突保留待机主裁决；可按组开关同步
- **身份标识模式**：每台机器自生成永久身份密钥，编号/组别/昵称只在路由侧映射；新机器自注册、机主在 Telegram 点按钮批准选组，调序只改路由侧
- **直连模式**：`/direct` 把 bot polling 临时（租约）或永久交给目标机器的原生 Telegram，路由与连接器保持在线；发 `/router` 切回，可选把经验同步回同组
- **忙碌与状态**：机器忙时新消息给排队/插话/取消替换的选择；`/ok` 主动向连接器查真实任务状态、健康与连通性，不靠自报空闲
- **离线队列与汇报**：机器离线时消息排队、上线自动送达；定时任务汇报分级转发，失败立即推、正常每日汇总
- **审批按钮**：Hermes 工具审批变成 Telegram 按钮，切换机器后仍可批准；支持按机器开启自动审批
- **多模态输入**：文本、图片、语音（连接器本机转写，可选依赖）、文件、视频、贴纸
- **连接器自动更新**：路由把新版连接器下发给各台，校验后自替换重启；每台本地副本完全一致
- **任务恢复插件**：附带 task-resume 插件，宿主机重启打断任务后自动带着上下文恢复执行

## 前置条件

本项目是路由与连接器，不包含 Hermes 本体。完整部署需要先备好：

1. **一个 Telegram bot**：在 Telegram 里找 [@BotFather](https://t.me/BotFather)，发 `/newbot` 按提示创建，拿到 bot token。这个 bot 专供路由使用，不要再让其他程序轮询它
2. **你的 Telegram 用户 ID**（填 `owner_tg_id`）：给 [@userinfobot](https://t.me/userinfobot) 发一条消息即可看到自己的 ID
3. **每台机器已装好能正常对话的 Hermes**（含可用的模型端点），并按下面配置开启 api_server、关闭本机 Telegram。Hermes 的 `config.yaml` 中：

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

   Hermes 的 `.env`（权限 600）中生成 `API_SERVER_KEY`（如 `openssl rand -hex 24`），连接器会通过 `HERMES_ENV` 读取它。改完重启 Hermes gateway，验收：带 key 请求 `http://127.0.0.1:8642/v1/models` 返回 200、不带返回 401
4. **路由主机能被各台机器访问**：连接器主动向外连路由的 WSS 端口（默认 `26511`），路由所在机器需开放该端口（云服务器安全组/防火墙放行，家宽需端口映射或隧道）；`ROUTER_HOST` 填各台机器能解析到的域名或 IP

## 快速开始

### 1. 部署路由（Docker Compose，推荐）

```bash
git clone https://github.com/xd88dx/hermes-router.git
cd hermes-router
cp router/config.example.json router/config.json   # 填 owner_tg_id（你的 Telegram 用户 ID）
cp router/.env.example router/.env                 # 填 TG_BOT_TOKEN，chmod 600
docker compose up -d
docker logs hermes-router   # 记下日志打印的 cert sha256 fingerprint
```

路由监听 WSS `26511` 端口，数据（SQLite、中央记忆、证书、身份映射）保存在命名卷中。证书为自签名，连接器用指纹锁定校验，不依赖域名证书。

### 2. 每台 Hermes 机器装连接器

连接器是单文件、仅标准库（语音转写为可选依赖）：

```bash
cp connector/connector.py ~/hermes-router/connector/
cp connector/.env.example ~/hermes-router/connector/.env  # 填 ROUTER_HOST 与证书指纹，chmod 600
python3 ~/hermes-router/connector/connector.py
```

首次启动连接器自生成身份密钥并向路由申请加入，你在 Telegram 里点按钮批准并选组即可。常驻运行用 systemd unit：把模板 `connector/hermes-connector.service.example` 里的路径改成本机实际路径后安装：

```bash
sudo cp hermes-connector.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now hermes-connector
journalctl -u hermes-connector -f   # 看到 connected as <编号> group=<组> 即接入成功
```

完整接入、保活看门狗与验收清单见 [docs/onboarding.md](docs/onboarding.md)。

### 3. 首次对话

路由与至少一台连接器都起来后，在 Telegram 打开你的 bot，发 `/start` 或 `/menu` 即可看到菜单；`/list` 应能看到刚批准的机器在线，选中它发一条消息验证回复。之后新机器重复第 2 步即可，批准与选组都在 Telegram 里完成。

### 本地直接运行路由

需要 Python 3.12 或更高版本：

```bash
pip install -r requirements.txt
cp router/config.example.json router/config.json
cp router/.env.example router/.env
cp connector/connector.py router/connector-latest.py  # 供路由下发更新
python3 router/router.py
```

## 配置

路由 `router/config.json`（无密钥）：

| 字段 | 说明 |
| --- | --- |
| `owner_tg_id` | 机主 Telegram 用户 ID，只有机主能操作 bot |
| `port` | WSS 监听端口，默认 `26511` |
| `admin_port` | 本机 admin API 端口，默认 `26512`，只听回环 |
| `chat_timeout_secs` | 单任务超时秒数，默认 `1800` |
| `farms` | 预注册机器（通常留空，靠自注册加入） |
| `report_summary_times` | 正常汇报每日汇总时间，如 `["21:00"]` |

路由 `router/.env`（密钥，权限 600）：`TG_BOT_TOKEN` 必填；`ADMIN_TOKEN` 可选，设置后启用本机 admin API；`FARM_KEY_<编号>` 可选，预注册机器的密钥。

连接器 `connector/.env`：`ROUTER_HOST`、`ROUTER_PORT`、`ROUTER_CERT_SHA256`（证书指纹锁定）、`HERMES_API_URL`、`HERMES_ENV`/`HERMES_HOME`、`REPORT_PORT`（本机汇报与状态口，默认 `18790`），详见 `connector/.env.example`。`FARM_KEY` 首次启动自生成写回，是机器永久身份，不要删除或更换。

## 使用方法

在 Telegram 里和 bot 对话即可，常用操作都有菜单按钮：

- 直接发消息：发给当前机器；引用回复某条消息则转给发那条的机器
- 临时指定：`@<组名>-<代号> 内容` 或 `@<组名> <代号> 内容`，不切换当前机器
- 切换：菜单选机器，或 `/muse <代号或昵称>`（组名按实际配置）
- `/list` 查看各组机器在线状态，`/ok` 主动查当前机器真实状态
- `/broadcast 内容` 群发全部机器；`/room <机器1> <机器2> <话题>` 开会话室轮流发言
- `/memory` 查看/编辑各组中央记忆，保存后同步全组；`/model` 查看与设置模型
- `/direct [组名] [代号] [租约分钟|permanent]` 直连目标机器原生 Telegram，直连中发 `/router` 切回
- 卡住时：`/cancel` 取消当前任务，`/discard` 丢弃卡死的会话线重新开始
- 定时任务汇报走连接器本机口 `POST http://127.0.0.1:18790/report`，或 `connector/report.sh <任务名> <ok|warn|fail> <正文>`

## 构建方法

```bash
# 构建路由 Docker 镜像
docker build -t hermes-router .

# 运行冒烟测试（无 Telegram 启动路由并查 admin 状态）
pip install -r requirements.txt
python3 -m unittest discover -s tests -v
```

CI 在每次推送时自动运行冒烟测试，并构建、冒烟测试 Docker 镜像。

## 部署方法

1. 路由端用 Docker Compose 启动（见快速开始），对外只需开放 WSS 端口 `26511`；admin API 只听回环，不要发布到公网
2. 连接器在每台 Hermes 机器上以 systemd unit 常驻，出站连接路由；出站需走代理时在 unit 里设置 `http_proxy`/`https_proxy`
3. 备份即备份路由数据卷（或 `router/data/`）：SQLite、中央记忆、证书与私钥、身份映射都在其中；证书更换后需更新各连接器的指纹锁定
4. 升级路由：拉取新代码后 `docker compose up -d --build`；连接器升级由路由自动下发，各台重连时自替换重启

## 常见问题

- **bot 没反应**：先查 `owner_tg_id` 是否填对（填错时路由会静默忽略消息）、`TG_BOT_TOKEN` 是否正确、是否有其他程序在轮询同一个 bot（同一 token 只能有一个轮询方）；再看路由日志 `docker logs hermes-router`
- **连接器连不上路由**：查 `ROUTER_HOST`/`ROUTER_PORT` 是否可达（防火墙、安全组、端口映射）、`ROUTER_CERT_SHA256` 是否与路由启动日志打印的指纹一致（数据卷被删重建后证书会变，指纹需同步更新）；出站需走代理的机器在 unit 里设置 `http_proxy`/`https_proxy`
- **加入申请没弹出来**：确认连接器日志已发出申请、路由在线、且你就是 `owner_tg_id` 本人；已批准过的机器重连不会再弹申请，路由按身份密钥认回原编号
- **机器在线但不回复**：查本机 Hermes gateway 是否运行、api_server 是否按前置条件开启、`API_SERVER_KEY` 是否与连接器读取的一致、模型端点是否可用；`/ok` 可主动查机器真实状态
- **记忆被中央版本覆盖**：首次接入前务必按 [docs/onboarding.md](docs/onboarding.md) 备份本机 `MEMORY.md`/`USER.md`；组内中央记忆以路由侧为准同步

## 安全说明

- bot token 只存在路由端（直连期间临时存在目标机器，返回时删除）；只有 `owner_tg_id` 能操作 bot
- 连接器与路由之间是 WSS 加证书指纹锁定；机器身份是自生成密钥的哈希映射，新机器加入必须经机主在 Telegram 批准
- 中央记忆存在路由侧，包含各组共享的长期记忆，数据卷请按敏感数据备份保管
- 密钥只放 `.env`（权限 600），不进 git、不进文档；仓库内的示例文件均为占位符

## 项目结构

```
hermes-router/
├── router/
│   ├── router.py                 # 路由本体
│   ├── config.example.json
│   └── .env.example
├── connector/
│   ├── connector.py              # 农场连接器（路由自动下发更新）
│   ├── report.sh                 # 定时任务汇报小工具
│   ├── hermes-connector.service.example
│   └── .env.example
├── plugins/task-resume/          # 任务中断自动恢复插件
├── docs/onboarding.md            # 新机器加入指南
├── tests/test_smoke.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── README.md                     # 中文说明（默认）
└── README.en.md                  # English
```

## 许可证

本项目采用 [GNU General Public License v3.0](LICENSE) 许可证。

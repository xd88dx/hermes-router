# task-resume 插件

宿主机休眠/重启打断 Hermes 任务时的自动恢复插件。

## 行为

1. 每轮任务开始（`pre_llm_call`）把任务原文写入
   `$HERMES_HOME/task-resume/journal.json`（原子写、600），状态 `running`；
   正常结束（`post_llm_call`）标 `done`。
2. 插件加载时发现 journal 是 `running` 且记录的进程已死，判定任务被
   重启打断，标 `interrupted`，并通过 Telegram 通知主人一次。
3. 主人发「继续」时，`pre_gateway_dispatch` 把它改写为 `/discard`，
   自动解除 unknown_execution 暂停，排队的保存消息随即运行。
4. 下一轮 `pre_llm_call` 注入恢复上下文：被打断的任务原文 + 先核对
   实际完成状态（文件、git status）、不重复已完成操作、写入逐项读回验证。
5. `/taskresume` 查看最近任务状态。

## 安装

```sh
mkdir -p ~/workspace/hermes/plugins/task-resume
# 把 __init__.py、plugin.yaml 放进去
# config.yaml 的 plugins.enabled 列表加一行： - task-resume
systemctl restart hermes-gateway
```

重启后在 Telegram 发 `/taskresume` 能看到状态即安装成功。
注意：重启 gateway 本身会打断正在跑的任务，选空闲时装。

## 边界

- 打断当轮的中间步骤不重放（副作用未知），靠恢复上下文让 agent
  先核对再继续；已落盘的完成部分不会重做。
- 旧版 Hermes 若缺某个 hook，注册失败会被跳过，其余功能照常；
  三个 hook 全缺时只有 `/taskresume` 和重启通知。
- 通知只在 config 里 telegram enabled 时发，token 只从 `.env` 读。

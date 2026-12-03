---
name: cloud-compute-skill
description: 为耗时脚本、编译和批量测试评估本机与 SSH 算力，或按用户请求检查和配置已授权主机。
---

# Cloud Compute Skill

日常流程见宿主加载的 `AGENTS.md`。尚未接入时按 [共享规则模板](AGENTS.global.md) 执行。任何支持标准 MCP 的 Agent 均可接入，也可直接调用命令行。云服务器通过标准 SSH 接入。

| 场景 | 操作 |
| --- | --- |
| 规划与执行 | 对实际待执行的耗时任务用工作区相对清单调用 `compute_plan`。可中断重跑的分片按清单约定用提交入口同时启动本机计算和评估。会话首次评估传 `first_check=true`。按授权用 `compute_submit` 或 `run`，再核对状态和产物。提交前生成并保存 `request_id`，响应丢失时用原 ID 查询或重试。见 [任务清单](README.md#执行现有脚本)。 |
| 显式查询 | 用户主动查询可用性时用 `compute_check` 或 `cloud_compute.py check`。用 `compute_probe` 查询工作区或查看硬件。只在结果含 `notice` 时提示一句。 |
| 显式接入服务器 | 读取已有 SSH 别名和固定配置 `~/.config/cloud-compute-skill/profile.json`。必要时运行 `hosts authorize ALIAS` 安装并验证本机公钥。标准 SSH 提示接收首次登录密码。验证环境后用 `hosts add` 登记。见 [接入说明](README.md#接入机器)。 |
| 安装、更新与排障 | 每个会话首次使用已安装版本时运行 `update_skill.py apply`。发现新版本并切换后重读本文件。按 [接入代理](README.md#接入代理) 和 [MCP 排障](README.md#mcp-排障) 核对工具与权限。 |

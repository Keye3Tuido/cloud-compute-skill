---
name: cloud-compute-skill
description: 为耗时脚本、编译和批量测试评估本机与 SSH 算力。按用户请求打开本机服务器管理面板，或代办已授权的 SSH 主机接入。
---

# Cloud Compute Skill

日常流程见宿主加载的 `AGENTS.md`。尚未接入时按 [共享规则模板](AGENTS.global.md) 执行。任何支持标准 MCP 的 Agent 均可接入，也可直接调用命令行。云服务器通过标准 SSH 接入。

| 场景 | 操作 |
| --- | --- |
| 规划与执行 | 对实际待执行的耗时任务用工作区相对清单调用 `compute_plan`。可中断重跑的分片按清单约定用提交入口同时启动本机计算和评估。会话首次评估传 `first_check=true`。按授权用 `compute_submit` 或 `run`，再核对状态和产物。提交前生成并保存 `request_id`，响应丢失时用原 ID 查询或重试。见 [任务清单](README.md#执行现有脚本)。 |
| 显式查询 | 用户主动查询可用性时用 `compute_check` 或 `cloud_compute.py check`。用 `compute_probe` 查询工作区或查看硬件。只在结果含 `notice` 时提示一句。 |
| 配置或管理服务器 | 按下列规则决定打开本机面板，还是为用户代办。 |
| 安装、更新与排障 | 每个会话首次使用已安装版本时运行 `update_skill.py apply`。发现新版本并切换后重读本文件。按 [接入代理](README.md#接入代理) 和 [MCP 排障](README.md#mcp-排障) 核对工具与权限。 |

## 用户自行配置或委托接入

- 用户说「我想自己配一台服务器」，或提出接入请求但未提供代办所需的连接配置时，在用户电脑上运行 `python3 ~/.agents/skills/cloud-compute-skill/cloud_compute.py hosts dashboard --register`，直接打开登记表单。「打开服务器管理」「我要管理已有服务器」使用同一命令，省略 `--register`。
- 保持启动面板的终端任务运行，拿到打开地址后即可回复。宿主可打开浏览器标签页时，用 `--no-open` 启动，再在宿主中打开终端输出的完整地址。若只能连接远端，用用户电脑上的本地启动命令作为入口。SSH 密码由用户在表单或 SSH 提示中填写。
- 用户明确委托代办且提供足以定位目标的 SSH 配置时，读取已有记录和 `~/.config/cloud-compute-skill/profile.json`，按授权检查连接。必要时用 `hosts authorize ALIAS` 验证公钥，环境检查通过后用 `hosts add` 登记。接手面板的待验证记录时，先用 `hosts list` 查看 `inactive` 中的别名、原因和已填参数。见 [接入说明](README.md#接入机器)。

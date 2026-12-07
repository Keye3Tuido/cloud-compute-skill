---
name: cloud-compute-skill
description: 为耗时脚本、编译和批量测试评估本机与 SSH 算力。按用户请求打开本机服务器管理面板，或代办已授权的 SSH 主机接入。
---

# Cloud Compute Skill

日常流程见宿主加载的 `AGENTS.md`。尚未接入时按 [共享规则模板](AGENTS.global.md) 执行。任何支持标准 MCP 的 Agent 均可接入，也可直接调用命令行。云服务器通过标准 SSH 接入。

| 场景 | 操作 |
| --- | --- |
| 规划与执行 | 实际执行耗时任务时，按授权用工作区相对清单直接调用 `compute_submit`，由服务负责探测、校准、选路和执行。宿主只接入命令行时用 `run`。仅预览时用 `compute_plan`。会话首次评估传 `first_check=true`。执行后核对状态和产物。提交前生成并保存 `request_id`，响应丢失时用原 ID 查询或重试。见 [任务清单](README.md#执行现有脚本)。 |
| 显式查询 | 用户主动查询可用性时用 `compute_check` 或 `cloud_compute.py check`。用 `compute_probe` 查询工作区或查看硬件。只在结果含 `notice` 时提示一句。运行时读取 `cuda_hosts`，静默选择后端。 |
| 配置或管理服务器 | 按下列规则决定打开本机面板，还是为用户代办。 |
| 安装、更新与排障 | 每个会话首次使用已安装版本时运行 `update_skill.py apply`。发现新版本并切换后重读本文件。按 [接入代理](README.md#接入代理) 和 [MCP 排障](README.md#mcp-排障) 核对工具与权限。 |

新写可并行的耗时计算脚本时，从 Skill 目录的 `job.example.py` 复制骨架并替换载荷，交付多核 CPU 路径，并为可交给 GPU 的计算实现 CUDA 路径；本机是 Apple 芯片 Mac 时再实现 Metal 路径。用 `backend: auto` 让服务选择，在 `gpu_backends` 列出已实现的 GPU 后端，按相同输入校验产物。对可拆分的任务，明确声明独立分片、依赖关系和上游产物。详见 [后端与任务依赖](README.md#为新脚本选择多核-cpu-或-cuda)。

## 查看服务器或接入

- 用户要自行登记服务器时，在用户电脑上运行 `python3 ~/.agents/skills/cloud-compute-skill/cloud_compute.py hosts dashboard --register`，直接打开表单。
- 用户要查看服务器状态、硬件或传输速率时，在用户电脑上运行 `python3 ~/.agents/skills/cloud-compute-skill/cloud_compute.py hosts dashboard`。面板从本机算力配置读取 SSH 主机，自动探测主机名、CPU、GPU、CUDA 与速率。
- 宿主能打开浏览器标签页时，可加 `--no-open` 启动，再打开终端输出的完整地址。保持面板进程运行。只能够连接远端时，给用户电脑上的本地启动命令。
- 用户明确委托代办接入且提供 SSH 配置时，按授权检查连接。需要时用 `hosts authorize ALIAS` 验证公钥，检查运行环境后用 `hosts add` 接入。见 [接入说明](README.md#接入机器)。

---
name: cloud-compute-skill
description: 在执行、编写或测试耗时脚本及启动编译前，比较本地、多台 SSH 主机与分批并行的总耗时和费用，接入未登记的主机并准备运行环境，按授权提交任务并查询日志与产物。用于批量测试、编译、数值计算和独立搜索任务。
---

# 首次使用时检查更新

每个会话首次使用已安装的 Skill 时，先运行 `python3 ~/.agents/skills/cloud-compute-skill/update_skill.py apply`。命令比较 GitHub 正式版本，仅在发现新版时下载、校验并切换共享链接。使用后续规则前，从共享入口重新读取 `SKILL.md`。更新失败时说明原因，继续使用已安装版本，本会话不重复请求。自定义安装位置的用法见 [版本更新](README.md#版本更新)。

# 脚本执行

1. 确认脚本运行环境、输入输出大小、每片计算量和传输边界。轻量任务直接本地运行。依赖本机工具链的任务只选兼容机器。
2. 用 `compute_probe` 或 `cloud_compute.py probe` 查看机器配置。获得授权后可包含配置好的 SSH 主机。使用同类负载的测量记录估算速度和并发。缺少记录时，在现有授权及预算内跑可代表完整任务的小样本。
3. 未登记的主机先通过 `hosts list` 查找 SSH 别名，或使用用户明确指定的别名。用 `hosts inspect` 或 `compute_host_inspect` 检查连接、系统和工具。缺少依赖时，调用 `hosts prepare` 或 `compute_host_prepare` 执行项目声明的检查与准备命令，确认复检通过。需要交互登录或提权时，由用户通过 SSH 完成。用实测速度和实际价格登记算力。操作入口和权限见 [接入说明](README.md#接入机器)。
4. 按 [任务清单](README.md#执行现有脚本) 声明命令、输入、时间和产物。仅将互不依赖的批次分片。需要 CUDA 时声明 `cuda` 能力，并让待测脚本验证 CUDA 执行情况。编译时分开验证目标架构和构建工具链。
5. 已注册 MCP 时调用 `compute_plan` 比较准备、传输、计算与回传时间。没有 MCP 时使用 `python3 <项目目录>/cloud_compute.py plan JOB.json`。已获上传授权的任务可使 MCP 参数 `use_cloud=true`，或为命令行加 `--allow-cloud`。使用 `check_hosts=true` 或 `--check-hosts` 过滤探测失败的主机。
6. 确定方案后通过 `compute_submit` 或 `run` 执行。用 `compute_status` 核对任务状态与产物，并用 `compute_logs` 按返回偏移持续读取日志。命令行输出实时日志及最终报告。失败后，确认重跑安全且可复现，再仅提交失败分片。实际提速用同一批输入、同一结果标准和端到端耗时衡量。

共享安装的目录链接指向同一份项目文件，可定位 [接入说明](README.md)。项目配置与代理宿主分别管理。

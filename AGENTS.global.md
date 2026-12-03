<!-- cloud-compute-skill:start -->
## 算力检查与执行评估

1. 需要为耗时计算、编译或批量测试评估执行位置时，先用 `compute_check` 或共享入口 `cloud_compute.py check` 重读配置并探测已登记且获准的服务器。普通对话、文档工作和轻量本机检查跳过探测。用户主动查询可用性时按需检查。会话首次算力评估用 `first_check=true` 或 `--first-check`。只转述返回的 `notice` 一句，其余静默。无可用云算力或检查失败时继续可行的本机工作。
2. 用 `compute_plan` 或 `plan` 比较本机、云端与分批的端到端耗时，计入资源余量、准备、传输、运行时间和费用。只拆分互不依赖的工作，按授权执行并核对产物。调用 `compute_submit` 前生成并保留一个 UUID 的 32 位小写十六进制 `request_id`。响应丢失时用同一 ID 查询 `compute_status`，或用原参数和原 ID 重试。探测、评估、提交和轮询全程静默。可以简报上一步的 `notice` 或需要用户处理的异常。
3. 仅在用户明确要求配置时接入服务器。先读取现有记录，只补问必要连接信息。公钥安装与固定配置路径见 `~/.agents/skills/cloud-compute-skill/SKILL.md`。
<!-- cloud-compute-skill:end -->

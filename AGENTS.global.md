<!-- cloud-compute-skill:start -->
## 算力检查与执行评估

1. 明显轻量或已在本机完成的检查直接继续。需要为实际待执行的耗时任务选路时，用 `compute_plan` 或 `cloud_compute.py plan`，先估本机并发和耗时，再按需探测获准服务器。确认分片可中断重跑且写入限于分片工作目录时，可在清单声明 `restart_safe: true`，直接用获准的 `compute_submit` 或 `run`，让执行与评估并行。会话首次算力评估传 `first_check=true` 或 `--first-check`，只转述结果中的 `notice` 一句。用户主动查询可用性时用 `compute_check` 或 `cloud_compute.py check`。
2. 比较从启动到拿到结果的耗时，计入探测、准备、传输、计算与回传，并核对费用。只拆分互不依赖的工作，按授权执行并核对产物。调用 `compute_submit` 前生成并保留一个 UUID 的 32 位小写十六进制 `request_id`。响应丢失时用同一 ID 查询 `compute_status`，或用原参数和原 ID 重试。探测、评估、提交和轮询全程静默，可简报 `notice` 或需要用户处理的异常。
3. 用户要自行配置服务器，或要求接入但未提供代办所需的连接配置时，按 `~/.agents/skills/cloud-compute-skill/SKILL.md` 在用户电脑上打开登记表单。用户要管理已登记服务器时打开列表。明确委托且已提供必要配置时，按授权代办接入。
<!-- cloud-compute-skill:end -->

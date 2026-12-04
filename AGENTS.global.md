<!-- cloud-compute-skill:start -->
## 算力检查与执行评估

1. 明显轻量的脚本和检查直接在本机执行，跳过调度。已经在本机完成的任务直接使用产物。实际执行耗时任务时，按授权直接调用 `compute_submit`，由服务探测、校准、选路和执行。已授权云端处理时传 `use_cloud=true`。宿主只接入命令行时用 `run`。仅需预览时用 `compute_plan` 或 `plan`。分片可中断重跑且写入限于分片工作目录时，声明 `restart_safe: true`，让执行与评估并行。会话首次算力评估传 `first_check=true` 或 `--first-check`，只转述结果中的 `notice` 一句。用户主动查询可用性时用 `compute_check` 或 `cloud_compute.py check`。
2. 比较从启动到拿到结果的耗时，计入探测、准备、传输、计算与回传，并核对费用。对结构已知的任务，把独立分片和依赖写进一份清单，一次提交。适合同机连续执行且只在分片内使用中间文件的命令用 `steps`，将需交付的文件写入 `outputs`。按授权执行并核对结果。调用 `compute_submit` 前生成并保留一个 UUID 的 32 位小写十六进制 `request_id`。响应丢失时用同一 ID 查询 `compute_status`，或用原参数和原 ID 重试。常规探测、评估、提交和轮询静默。读取规划、提交和 `compute_status` 中的 `notice`，同一条只转述一次。云机环境未就绪或不兼容时，结果中的 `issues` 列出被排除的机器、缺项、诊断和建议修复。说明涉及的机器、已知缺项及本次回退，由 AI 判断是否修复，任务可在本机运行时继续执行。服务不自动修改云机环境。
3. 新写耗时计算脚本时，先识别可并行的工作。可并行的 CPU 路径按分配核数运行。任务存在适合 GPU 的计算时，交付多核 CPU 路径，并为可用的 GPU 实现对应路径：云端或本机有 NVIDIA GPU 时实现 CUDA，本机是 Apple 芯片 Mac 时实现 Metal。使用 `"backend": "auto"`，在 `gpu_backends` 中列出已实现的 GPU 后端（`cuda`、`metal`），让服务静默选择。脚本按环境变量 `CLOUD_COMPUTE_BACKEND`（`cpu`、`cuda`、`metal`）选择路径。按相同输入验证各后端的产物，并让脚本在实际执行成功后写出后端标记。CUDA 能力作为结构化结果供程序使用，不单独提示用户。
4. 大任务的清单填写 `"optimize": "fastest"`，按代表性实测填写估时和传输量。缺少可信云端估时且可安全构造同工作负载的短样本时，在清单声明 `calibration`，由运行器在后台校准。查看计划的最优性和耗时差距，只有模型已证明最优时才称为最优。
5. 用户要查看服务器状态、配置或网速时，按 `~/.agents/skills/cloud-compute-skill/SKILL.md` 在用户电脑上打开探测面板。用户要自行接入时直接打开登记表单。明确委托且已提供必要配置时，按授权代办接入。
6. 断线后按原任务 ID 查询 `compute_status`。存在 `recoverable_shards` 且连接恢复时，按原授权调用 `compute_recover` 取回结果，随后查询同一任务。确认分片可重跑后才重新提交。
<!-- cloud-compute-skill:end -->

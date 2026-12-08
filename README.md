# Cloud Compute Skill

Cloud Compute Skill 用同一入口在本机、单台云主机或多台主机间安排脚本。执行前比较预计总耗时和费用。共享输入每台主机传一次，独立分片可选择预传全部输入或随分片滚动传输。运行时持续输出日志，每个分片完成后立即取回声明的文件。

## 适用范围

只有任务适合多核 CPU 或 GPU 并行计算，且计算量足够大时，本 Skill 才能提速。

计算量不够大时，不会有明显的加速效果，甚至会拖慢任务进度，因为编写 CUDA 等并行适配需要耗费大量时间。

## 接入代理

从 [GitHub Releases](https://github.com/Keye3Tuido/cloud-compute-skill/releases/latest) 下载 `cloud-compute-skill.skill`，将其作为 ZIP 解压。以下命令也适用于克隆仓库后的目录。

源码仓库的 `runtime/` 存放调度器、主机管理与 MCP 实现，`examples/` 存放示例，`scripts/` 存放发布工具，`tests/` 存放测试。根目录保留命令入口。发布包将运行文件和示例放在同一层，以便已有安装使用原更新器升级。维护者可用 `python3 scripts/build_release.py /tmp/cloud-compute-skill.skill` 生成安装包。

在项目目录运行 `python3 install_skill.py`，将 Skill 链接到 `~/.agents/skills/cloud-compute-skill`。各代理按自己的方式加载共享 Skill。项目级规则可从 [AGENTS.md](AGENTS.md) 接入，Skill 与 CLI 可独立使用。

全局评估入口保存在 `~/.agents/AGENTS.md`。使用默认共享位置运行 `install_skill.py` 时会安装规则。已有安装可以用 `install_skill.py --rules-only` 单独接入。安装器只更新 Cloud Compute 标记内的区块。规则模板更新后，使用同一命令同步。

让宿主读取共享规则，或用 `--rules-only --agents-file PATH` 同步至宿主原生入口。

| 宿主 | 全局规则入口 |
| --- | --- |
| Codex | `~/.codex/AGENTS.md` |
| Claude Code | `~/.claude/CLAUDE.md` |
| Gemini CLI | `~/.gemini/GEMINI.md` |
| OpenCode | `~/.config/opencode/AGENTS.md` |
| Cursor、GitHub Copilot 等 | 宿主的全局规则设置，或导入共享文件 |

宿主需要独立注册 MCP。注册后开启新会话加载工具和规则。全局规则适用于宿主加载它的工作区。MCP 提交权限由服务配置决定，规则不会绕过权限或拦截任意 shell 命令。

### 共享服务与生命周期

macOS 可以安装用户级 `launchd` 服务。以下命令在项目目录运行，把 `WORKSPACE` 改为实际受信工作区。省略 `--allow-submit` 时，服务只开放规划和查询。

```sh
ENV="$HOME/.local/share/cloud-compute-skill/venv"
WORKSPACE="/absolute/path/to/trusted-workspace"
python3 -m venv "$ENV"
"$ENV/bin/python" -m pip install -r requirements-mcp.txt
"$ENV/bin/python" service_control.py install --workspace "$WORKSPACE" --allow-submit
```

将 MCP 宿主设置为以标准输入输出启动虚拟环境中的 Python，参数为 `mcp_relay.py` 的绝对路径。多个宿主共享同一个服务。Linux 可由用户级系统服务运行 `mcp_server.py --workspace PATH --read-only --socket PATH`，并设置失败重启。套接字的目录须属于当前用户且权限为 `0700`。服务不监听 TCP 端口。

| 运维命令 | 行为 |
| --- | --- |
| `service_control.py ensure` | 复用健康服务，或加载已安装的服务并确认 MCP 握手 |
| `service_control.py status` | 查询运行状态并验证 MCP 服务身份 |
| `service_control.py stop` | 从当前用户会话卸载服务，停止保活 |
| `service_control.py restart` | 停止并重新加载服务，应用源文件更新 |

登录时加载服务，异常退出由 `launchd` 重新拉起。允许提交任务的服务默认使用 `ProcessType: Interactive`，避免本机计算子进程继承后台 CPU 和 I/O 限制；重启时会迁移缺少该设置的旧版共享服务，并保留已配置的值。只读服务保留系统默认限制。客户端退出不停止服务。Agent 不需要执行运维命令。已提交的后台任务独立于 MCP 进程，服务重新上线后可按任务 ID 查询文件中的结果。停止 MCP 不会关闭云实例或取消已提交任务。

不使用共享服务时，可参照 `mcp.example.json` 让宿主直接启动 `mcp_server.py`。源码仓库中的示例位于 `examples/`。直接模式继续支持原有参数，连接随宿主生命周期退出。

### MCP 权限

- **查询**。`compute_probe` 读取本机配置。启动时提供 `--allow-probe` 后，代理可显式查询已配置主机，查询通过 SSH 运行硬件检测并返回配置。`--allow-cloud` 同时许可这类查询。状态和日志工具可读取该工作区的任务记录。
- **新主机与环境准备**。通过可重复的 `--allow-host ALIAS` 指定允许探测的新主机。用于登记和准备环境的主机也必须列在此名单。启动时加 `--allow-enroll` 才开放登记工具，且使用固定的主机配置文件。加 `--allow-setup` 才开放准备工具。`--read-only` 隐藏这两项写入能力。环境准备命令使用对应的 SSH 账户，可更改该账户有权访问的远端文件。只在受信工作区启用准备工具，并使用项目确认的配方。主机发现和环境准备权限独立于任务上传权限。
- **提交**。服务默认提供 `compute_submit`。以 `--read-only` 启动时，仅注册查询和规划工具。服务用启动账户的权限执行受信清单中的命令。工作区路径限制清单来源，任务进程继承系统账户可用的权限。只向受信代理开放提交能力。
- **上传与远端执行**。服务启动参数须包含 `--allow-cloud`，调用方还须为本次提交传 `use_cloud=true`。只向主机配置中选出的 SSH 目标传送任务清单声明的文件。远端命令使用 SSH 别名对应的账户和权限。
- **取回云端结果**。可提交且启用 `--allow-cloud` 的服务提供 `compute_recover`。它用原任务 ID 从仍启用的原主机取回声明的产物和执行状态。`compute_status` 查询本机保存的状态。

任务在 `.cloud-compute-results/mcp/` 保留日志、状态及产物。每次发起 MCP 提交时生成一个新的 UUID，传入其 32 位小写十六进制 `request_id`。该值也是 `job_id`。响应丢失后，可用它直接调用 `compute_status`，或以相同参数和相同 ID 重试。服务复用已有记录，不再启动任务。每次提交后，服务在后台清理已结束的旧任务：默认保留最近 50 个，并删除 7 天前结束的任务，可用 `--keep-runs` 和 `--keep-days` 调整。正在运行的任务和仍有云端回执、可用 `compute_recover` 取回的任务不会被删除。已删除任务的 ID 无法再查询，需要长期保存的产物请复制到别处。命令行 `run` 写入的 `.cloud-compute-results/run-*` 不在清理范围内。共享服务允许当前系统账户上的宿主连接。工作区限制清单和数据的位置，所提交的程序运行权限由系统账户决定。共享服务的远端探测和上传分别由 `install --allow-probe` 和 `install --allow-cloud` 启用。每次上传仍需显式传入 `use_cloud=true`。

### MCP 排障

| 错误 | 处理 |
| --- | --- |
| `workspace_boundary`、`manifest_path_required`、`manifest_not_found` | 用 `compute_probe` 核对受信工作区，提交其中的相对清单路径。 |
| `remote_probe_disabled`、`cloud_execution_disabled` | 核对服务权限。只查询用 `--allow-probe`，允许提交到已登记主机用 `--allow-cloud`。 |
| `availability_check_failed` | 检查固定配置及状态目录，本机任务可照常执行。 |
| `mcp_unavailable`、`mcp_timeout` | 核对服务和套接字。已有 `request_id` 时，按该 ID 查询或原样重试。旧客户端未提供 ID 时，先检查任务记录再补跑。 |

## 版本更新

从 `v0.2.0` 起，遵循本项目使用规则的代理会在每个会话首次使用 Skill 时执行更新命令。关闭宿主或无人调用时，需要由宿主安排触发。也可手动运行下列命令。

```sh
python3 ~/.agents/skills/cloud-compute-skill/update_skill.py check
python3 ~/.agents/skills/cloud-compute-skill/update_skill.py apply
```

`check` 查询版本。`apply` 查询后仅在有新版时下载，核对下载地址、SHA-256、包结构和版本，然后原子切换共享链接。旧目录保留，更新结果中的 `previous_path` 指向上一版。算力配置和已有任务仍留在原位置。通过共享目录安装的 macOS 服务在重启时从共享入口加载新版。首次从旧版迁移时，从共享目录运行 `service_control.py restart`，它会修正指向旧版安装目录的启动配置。直接从独立源码目录安装的服务随该目录更新。自定义 Skill 目录时，为更新命令加 `--skills-dir`。

`v0.1.0` 的安装包没有更新脚本。首次迁移时，从 GitHub Releases 下载并解压 `v0.2.0` 或后续安装包，在解压目录运行 `python3 update_skill.py apply`。它会识别旧安装并更新原共享入口。Git 工作目录仍可按平常的 Git 流程维护。

## 接入机器

### 打开服务器探测面板

向已接入本项目的本地 AI 说「打开服务器探测面板」或「查看服务器状态」，也可在项目目录运行：

```sh
python3 cloud_compute.py hosts dashboard
```

面板仅监听本机。加 `--register` 可直接打开登记表单。加 `--no-open` 可只获取浏览器地址。安装后的入口是 `python3 ~/.agents/skills/cloud-compute-skill/cloud_compute.py hosts dashboard`。

从左侧列表选择本机算力配置中的 SSH 主机，在右侧查看服务器报告的主机名、CPU 型号和配额、各张 GPU 的型号、显存和利用率、CUDA 可用状态，以及 SSH 双向实测速率。面板打开时会自动检查，保持可见时每 30 秒刷新，切换主机也会触发测速。速率是当前连接中短样本的传输速率。

点击右上角「登记服务器」，填写 SSH 命令和密码。已支持免密登录时，密码可以留空。面板完成 SSH 授权后自动探测，授权失败时可在详情中重新验证。登记复用本机算力配置，密码不写入配置。

在主机详情可停用、启用或删除本机记录。停用或删除后，尚未开始的分片会重新选路。删除会同步移除该记录及面板为它创建的 SSH 别名。

### 使用命令行接入

耗时任务通过 `compute_submit` 提交，或在命令行用 `python3 cloud_compute.py run`。`compute_plan` 和 `plan` 用于预览。探测由选路程序按需发起。会话首次评估传 `first_check=true` 或 `--first-check`。首次评估或配置变化时，如果预测不值得连接云端，`notice` 会标明本次未探测。实际探测时复用同次连接的结果，首次评估、配置变化或可用状态变化时返回 `notice`。并行评估生成的提示可通过 `compute_status` 读取，轮询时对同一条消息只转述一次。已授权主机环境未就绪时，云端任务会收到涉及主机和已知缺项的提示，仍可执行的本机任务继续运行。`compute_plan` 和 `compute_submit` 同时返回 `issues`，逐台列出被排除的原因、诊断（例如 `python3` 只在非交互 SSH 的 PATH 之外）、找到的备用解释器和建议修复。服务只报告，不自动改动云机环境，是否修复由 AI 决定。主动查询服务器可用性用 `compute_check` 或 `python3 cloud_compute.py check`。

本机需要 Python 3.9+ 和 OpenSSH。已开机的云实例可通过用户已有的 SSH 配置接入。新端点可将平台提供的主机、用户名、端口和身份文件写入 `~/.ssh/config`。首次连接先核对已知主机指纹并确认 SSH 能免交互登录。脚本沿用本机 SSH 密钥、认证代理及已知主机配置。

```sshconfig
Host my-compute
    HostName YOUR_HOST
    User YOUR_USER
    Port YOUR_PORT
    IdentityFile ~/.ssh/YOUR_KEY
    IdentitiesOnly yes
```

对明确获准接入的新主机，`hosts authorize ALIAS` 先检查公钥登录，再用本机 `ssh-copy-id` 安装并重测。公钥默认是 `~/.ssh/id_ed25519.pub`，也可用 `--public-key` 选已有公钥。需要密码时从 SSH 的终端提示输入。`--trust-new-host` 适用于已核对地址并允许信任首次呈现主机密钥的接入。主机密钥已存在但发生变化时，OpenSSH 会拒绝连接。

用 `hosts list` 查看 SSH 配置内尚未登记为算力的别名。`hosts inspect` 只连接指定主机，即使远端没有 Python 也会检查系统、架构、工作目录与必需命令。Python 可用时还会读取 CPU、内存、GPU 等信息。`--require` 可重复指定任务所需的命令。版本与功能使用环境配方中的检查命令，例如 `nvcc --version` 或脚本自身的 CUDA 检查。

```sh
python3 cloud_compute.py hosts list
python3 cloud_compute.py hosts inspect my-compute --require gcc
python3 cloud_compute.py hosts prepare my-compute /path/to/setup.example.json
python3 cloud_compute.py hosts add my-compute --speedup 2.5 --up-mbps 80 --down-mbps 120 \
  --price-per-hour 1.9
```

环境配方由项目提供。参照 `setup.example.json`，给 `check` 写检查命令，给 `setup` 写安装或配置命令。每条命令用参数数组表示。检查通过时直接返回。检查缺失时依序执行准备命令，随后重跑检查并报告结果。命令从 SSH 登录目录开始，同一步内需切换目录时可使用受信配方中的 `sh -c`。需要系统软件、CUDA 驱动或管理员权限时，使用有相应权限的账户和明确的安装命令。需要密码、多因素登录或交互提权的步骤由用户通过正常 SSH 会话完成。

`hosts add` 先复检基础运行环境，再写入固定的 `~/.config/cloud-compute-skill/profile.json`。启用 MCP 登记时也使用同一路径。先按代表性任务校准速度和传输，可查到小时费率时录入实价。未取得费率时省略该值，规划报告将费用标为未知。手工初始化可将 `profile.example.json` 复制到该位置，替换示例值。`hosts` 可包含多个平台，每个别名唯一，所有价格使用同一种货币。数字 `budget` 是费用上限，费用未知的路线不会通过该上限。明确设置 `budget: null` 表示按耗时选路，实际提交仍需要云端授权。示例数值用于展示格式。

| 配置 | 含义 |
| --- | --- |
| `local_slots` | 本机并发上限。省略时按本机 CPU、可获取的内存余量及每片资源需求估算。已有显式上限继续生效。 |
| `hosts[].slots` | 可选的云端并发上限。省略时按实时资源估算，已有上限继续生效。 |
| `tags` / `local_tags` | 已验证的环境能力，例如 `cuda`、`linux`、`macos`、`xcode`。 |
| `speedup` | 代表性分片在本机与这台主机上的耗时比，例如本机 30 秒、云端 12 秒填 `2.5`。云端更慢可填小于 `1` 的值。 |
| `up_mbps` / `down_mbps` | 从本机到该实例的有效上传和下载速度，单位 Mbps。压缩打开时填按原始文件大小计算的有效吞吐。 |
| `setup_seconds` / `transfer_seconds` | 远端固定准备时间 / 单次传输固定开销，单位秒。 |
| `price_per_hour` / `up_price_per_gb` / `down_price_per_gb` / `fixed_cost` | 实例小时价、上传和下载每 GB 单价、每次任务固定成本。后 3 项默认 0。 |
| `dynamic` | 设为 `true` 时，云端方案使用滚动传输，独立分片可由多个执行槽动态领取。默认同时比较整批预传与滚动传输。 |
| `budget` / `min_saving` | 单次预计费用上限，以及有本地基线时的最低预测节省比例。默认分别为 0 和 0.2。要只接受预计节省超过 80% 的云计划，可设为 `0.8`。 |
| `work_root` / `operation_timeout` / `compress` | 已存在的远端临时目录父路径，默认远端家目录。单次 SSH 文件操作超时默认 300 秒。预计上传或回传超出该时限的方案不参与选路。输入 tar 可选 gzip 压缩，默认关闭。 |

### 查询本机与服务器

```sh
python3 ./cloud_compute.py probe --remote
```

输出带采集时间、可达性、操作系统、架构、CPU 型号与配额、内存、可检测 GPU 和负载。配置多个 `hosts` 后会并发查询。操作系统或驱动未返回的字段使用 `null` 或空列表。容量可用于核对配置中的执行槽，速度比仍应从代表性任务实测。`plan` 和 `run` 在需要比较云端方案时探测主机。默认使用轻量的本机容量信息。`--check-hosts` 可补充完整的本机硬件报告。

## 执行现有脚本

`resources` 可填写每个分片的峰值资源估算，单位分别为核心数、MiB、MiB 和百分比。`cpu_cores`、`memory_mib`、`gpu_memory_mib` 和 `gpu_percent` 默认估算为 1 核、1024 MiB、4096 MiB 和 50%。GPU 字段仅用于要求 GPU 的任务。单片编译用 8 核、4 GiB 时，可填写 `"resources": {"cpu_cores": 8, "memory_mib": 4096}`。

将任务 JSON 放在输入文件所在的工作根目录。从其他项目运行时，将示例中的 `./cloud_compute.py` 换成执行入口的绝对路径。下面以两个可独立运行的批次为例，单脚本整批执行时写一个条目即可。

```json
{
  "shared": ["run_batch.py"],
  "jobs": [
    {
      "id": "part-a",
      "argv": ["python3", "run_batch.py", "inputs/a.csv", "result.json"],
      "inputs": ["inputs/a.csv"],
      "outputs": ["result.json"],
      "local_seconds": 180,
      "output_mb": 0.1,
      "timeout_seconds": 300
    },
    {
      "id": "part-b",
      "argv": ["python3", "run_batch.py", "inputs/b.csv", "result.json"],
      "inputs": ["inputs/b.csv"],
      "outputs": ["result.json"],
      "local_seconds": 220,
      "output_mb": 0.1,
      "timeout_seconds": 300
    }
  ]
}
```

```sh
python3 ./cloud_compute.py plan job.json --allow-cloud
python3 ./cloud_compute.py run job.json --allow-cloud
```

省略 `--allow-cloud` 时只考虑本机。`plan` 读取清单，测量已声明输入的大小，再按本机可用资源、任务估时和服务器配置比较路线。有提速空间时才通过 SSH 实测连接耗时和服务器当前可用容量。对单个分片，只探测有望满足收益、预算和时限的主机。上传、回传按文件大小、配置中的上下行速率及测得的 SSH 开销估算。缺少估时且本机可运行时优先本机。显式 `--sample-worker` 或本机无法执行的任务仍可按授权探测。`run` 在独立工作目录运行每片，脚本依赖的代码和输入以相对路径显式列出。输入和产物为普通文件，目录产物可以由脚本先打包。`requires` 可限制机器能力，例如 `["cuda"]`。CUDA 能力以运行时探测为准，其他能力标签由用户声明。

`local_seconds` 填写同类分片在本机实际执行入口、相近并发下的估时。已用代表性样本校准云端命令时，可在分片中填写 `"worker_seconds": {"my-compute": 23}`。该数值覆盖这台主机对该分片的通用 `speedup` 估值，握手、传输和回传仍单独计入。对 CPU 和 GPU 性能差异大的任务，按实际使用的实现分别校准。

只有分片可安全重复执行、写入仅限分片工作目录、子进程留在同一进程组时，才声明 `"restart_safe": true`。`run --allow-cloud` 或获准的 `compute_submit` 会先启动本机执行，同时评估云端。预估云端能提前交付并达到收益门槛时，才尝试在云端执行尚未完成的分片。本机继续计算，先成功交付完整产物的一边生效，另一边随即取消。远端探测、尝试和清理可以在本机完成后结束。提交返回的 `plan` 是起始路线，最终报告记录每片实际运行位置及云端尝试。明显轻量的任务直接运行脚本可省掉调用和准备工作目录的开销。

声明 `restart_safe` 的任务在本机执行期间继续检查配置过的主机。开局不可达或没有空闲槽位的主机按剩余工作量每 2 到 30 秒重探一次：先只测连通性，恢复后再读取容量；新上线的主机自动加入同一工作队列，后续分片按实测速度分配，不需要重新提交或用户提醒。可用性变化写入运行目录的 `.notice` 和汇总的 `notice`，主机上线、离线或全部离线各报告一次；全部离线且本机有可行路线时任务照常在本机完成。已加入的主机在中途断开时同样写入提示，它持有的分片退回队列，由其他通道接着执行。预测本机已足够快的短任务不做这次探测。

选路报告的 `planning_seconds` 记录规划耗时。比较云端收益时也计入已花费的远端探测时间 `remote_probe_seconds`。运行结果的 `total_seconds` 包含该次运行的规划、执行和回收，独立运行的远端清理除外。对比策略时，如果先单独生成计划或通过 MCP 提交，还要把对应请求及等待结果的时间计入端到端实测。

有可行本机方案时，探测最多使用预计提速空间，且不超过本机估时的四分之一。MCP 的规划、提交和执行可复用同一清单及配置下 5 秒内的完整硬件观测。执行时重新计算可用槽位和预留，并在建立远端工作目录的同一次连接内复核当前容量。容量下降到不足时，在上传前改选路线。

实时日志和完成事件写往标准错误。每次运行在 `.cloud-compute-results/run-*` 保存产物和 `summary.json`，也可传 `--output` 更改目录。`command_seconds` 含启动命令的开销，云端还含该次 SSH 开销。每片完成后立即在 `.status/` 保存退出码、产物路径、耗时与错误信息。脚本可用行缓冲或主动刷新来及时显示进度。`timeout_seconds` 限制命令时长。规划排除预计命令时长达到限制的安排。若动态取批不能满足所有主机的时限约束，则按可行的固定分配执行。省略该字段时取 1,800 秒与两倍本机估时中的较大值。

## 为新脚本选择多核 CPU 或 CUDA

可并行的耗时计算应支持多核 CPU。主要计算适合 GPU 时，同时交付 CUDA 实现。选择 `"backend": "auto"` 后，MCP 会探测实际可用设备，按显存、资源和权限筛选路线，再比较 CUDA 和 CPU 的预计交付时间。无可行 CUDA 路线时继续使用 CPU。

清单没有云端 CUDA 实测估时、且声明了 `"restart_safe": true` 时，服务不等测速：本机任务立即启动，未测过的机器与本机在同一个工作队列上取片。每台机器按实测或配置的槽位数开通道；未测速的机器同一时间只持有一个分片，脚本返回后按实测耗时替换声明值，再按槽位数并行取片。已测速的机器空闲时先领新分片，队列派完后，空闲且明显更快的一方可以再跑一份正在执行的分片，先完成的结果生效，其余副本取消；失败或无法启动的机器只退出该分片，分片回到队列交给其他机器，全部机器都失败时才记为未启动。GPU 被其他任务占满时该机器暂时没有槽位，空闲后自动加入队列；全程没有一个一次性的切换决定，也没有一次性交换。本机分片超过声明时间只影响其他机器提前接手的判断，不影响已交付的结果。测速和分配不受 `budget` 限制。

本机是 Apple 芯片 Mac、清单在 `gpu_backends` 中列出 `metal` 并声明 `"restart_safe": true` 时，Metal 作为本机的一条通道加入同一个队列，传入 `CLOUD_COMPUTE_BACKEND=metal`。Metal 能跑的分片在该通道活动期间不再派给本机 CPU 通道，避免同一台机器上用最慢的实现跑分片；Metal 失败一次后该通道停止，这些分片随即交给 CPU 通道，本机结果照常交付。结果中的 `local_gpu.won` 列出由 Metal 完成的分片，`backend` 为 `mixed`。`gpu_backends` 默认为 `["cuda"]`，未列出 `cuda` 时不会规划云端 CUDA 路线。只在初始路线为本机时启用 Metal 通道。

分片按 `backend` 分为 CPU 专用与 GPU 可用两类。CPU 专用分片只派给速度经过实测的主机：清单里的 `worker_seconds`、上一次运行记录的实测比例，或本机；仅有 `speedup` 声明的远端主机不会被用来跑 CPU 专用分片，分片留在本机。远端每个分片完成后按实测耗时与声明耗时的比例记入本机状态目录，后续规划和运行时分配都优先使用该实测值，其次是清单里的 `worker_seconds`，最后才是 `speedup`。

结果中的 `cuda_measurement` 记录参与测速的主机和每秒本机耗时对应的 GPU 耗时；`switch.winners` 列出由远端完成的分片，`switch.canceled` 列出被更快的副本取代的副本，`switch.finished` 记录各通道完成的分片数，本机明显超出声明时间时 `switch.local_overrun` 给出实测倍数，`switch.backend` 为 `cuda` 或 `cpu`；路线含 CUDA 分片时 `backend` 为 `mixed`。CUDA 探测结果写入 `cuda_hosts`，可用性通知只报告登记和连接状态。

脚本按 `CLOUD_COMPUTE_BACKEND` 选择实现。CPU 路径用 `CLOUD_COMPUTE_CPU_THREADS` 设置线程池或进程池的上限，并在清单的 `resources.cpu_cores` 声明每片核数。CUDA 路径读取 `CLOUD_COMPUTE_CUDA_DEVICE` 选择当前进程可见的设备，运行实际计算并核对结果。成功后将 `cpu` 或 `cuda` 写到 `CLOUD_COMPUTE_BACKEND_REPORT` 指定的文件。远端 CUDA 分片和 `hosts inspect` 在 `PATH` 找不到 `nvcc` 时，会把 `/usr/local/cuda/bin`、`/usr/local/cuda-*/bin` 或 `/opt/cuda/bin` 中第一个装有 `nvcc` 的目录追加到 `PATH`，并设置 `CUDA_HOME`，脚本可直接调用 `nvcc`。执行器检查报告与调度一致。用同一输入比较两个后端的产物。仅支持 CUDA 的现有脚本仍可声明 `"requires": ["cuda"]`。

自动后端清单中，`local_seconds` 和 `worker_seconds` 分别填写 CPU 的本机与远端分片估时，`cuda_local_seconds` 和 `cuda_worker_seconds` 对应 CUDA 路径。每台远端机器的实测分片时间覆盖通用算力比。缺少 CUDA 本机估时时，CPU 本机时间只用于临时选路参考，报告标记 `cuda_local_reference_provisional`。

### 端到端样例

新建任务时从 `examples/job.example.py` 复制一份，改名后替换其中的 `CPU_SOURCE`、`CUDA_SOURCE` 和 `REFERENCE`，目录结构和命令沿用。源码仓库中位于 `examples/`，安装包把它放在 Skill 根目录的 `job.example.py`。样例是一个可运行的分片求和任务：

```sh
cp ~/.agents/skills/cloud-compute-skill/job.example.py ./job.py
python3 job.py manifest --cpu-seconds 0.2 --cuda-seconds 0.01
python3 cloud_compute.py run job.json --allow-cloud
python3 job.py collect .cloud-compute-results/run-XXXX
```

`manifest` 生成带 `calibration` 的清单；`shard` 是清单里的执行入口，按 `CLOUD_COMPUTE_BACKEND` 选择实现、先与 Python 结果核对、只写声明的输出并上报实际后端；`calibrate` 是 `calibration.argv` 指向的样本，由服务计时，标准输出不参与判断；`collect` 读取调度器保存的 `.status/<id>.json` 再合并产物。

脚本必须遵守的契约：

| 名称 | 用途 |
| --- | --- |
| `CLOUD_COMPUTE_BACKEND` | 执行后端：`cpu`、`cuda` 或 `metal` |
| `CLOUD_COMPUTE_BACKEND_REPORT` | 写入实际运行的后端；`backend: auto` 时执行器据此核对选路 |
| `CLOUD_COMPUTE_CPU_THREADS` | CPU 实现的线程上限，与 `resources.cpu_cores` 对应 |
| `CLOUD_COMPUTE_CUDA_DEVICE` | CUDA 实现的可见设备序号 |

每次运行在 `.cloud-compute-results/run-*` 下保存 `summary.json`、`.status/<id>.json` 和各分片目录。`.status/<id>.json` 的字段是 `id`、`host`、`exit_code`、`backend_requested`、`command_seconds`、`outputs`、`state`、`backend_reported`、`elapsed_seconds`；`state` 为 `succeeded` 时才交付该分片的 `outputs`。分片目录 `<run>/<id>/` 只包含声明的输出，读取器应校验 `backend_reported` 与产物记录的后端一致。

需要 Metal 时在同一份样例上增加 `metal` 分支：用 `c++ -O3 -std=c++17 -fobjc-arc bridge.mm -framework Metal -framework Foundation` 编译桥接程序，由它读取 `.metal` 源文件、用 `newLibraryWithSource` 编译内核并调用，再把 `metal` 加入 `gpu_backends`。Metal 只作为本机通道，不派给远端。

## 声明任务依赖和中间产物

每个 `jobs` 条目是一个调度分片。多个互不依赖的分片可由本机多进程、同一云主机或多台主机并发运行。需要等待上游成功时填写 `depends_on`。需要使用上游文件时填写 `from_jobs`，例如 `"from_jobs": {"left.txt": ["part-a", "out.txt"], "right.txt": ["part-b", "out.txt"]}`。服务会自动加入这些依赖，并把声明过的上游产物放到下游工作目录中的指定路径。自动后端清单可给只需 CPU 的汇总步骤设置 `"backend": "cpu"`。有多个后端的同一阶段采用满足 CUDA 资源需求的主机集合。指定部分任务执行时，服务自动纳入其上游任务。

步骤只在同一台机器上顺序执行，且中间文件只给下一条命令使用时，在同一分片里用 `steps` 替代 `argv`。每个步骤是独立的参数数组，所有步骤共用工作目录和后端，任一步失败即停止。`inputs` 列出已有文件，`outputs` 只列需要交付或供其他分片使用的产物。填写整个分片的总耗时、总超时及资源峰值。只在所有步骤均可安全重跑时声明 `restart_safe`。

```json
{
  "id": "prepare-and-analyze",
  "steps": [
    ["python3", "prepare.py", "source.csv", "intermediate.bin"],
    ["python3", "analyze.py", "intermediate.bin", "result.json"]
  ],
  "inputs": ["prepare.py", "analyze.py", "source.csv"],
  "outputs": ["result.json"],
  "local_seconds": 120,
  "timeout_seconds": 300
}
```

适合并行或需要分别选择机器的分片仍放在同一份任务清单中，由一次 `compute_submit` 启动。`compute_status` 读取本地运行状态，后续阶段由服务自动启动。

MCP 在提交前验证任务图，报告可并行阶段、最大并行宽度和已声明本机计算时间的关键路径。后续阶段等上一阶段结束，再按产物实际大小、实时容量、已授权主机、传输开销和剩余预算重新选路。上游失败只阻塞其依赖者。多阶段计划的 `initial_stage_only` 指明初次估时仅覆盖首阶段，结果报告记录每个执行阶段的估时和实际耗时。命令内部的循环与数据依赖由脚本和清单作者确定。阶段之间按批次同步，因此含依赖的计划仍可能有进一步并行优化的空间。

## 优先最短交付时间

为大任务在清单顶层填写 `"optimize": "fastest"`。按代表性样本填写本机估时、云端命令估时和输入输出大小。规划在预算、资源容量和时限内比较本机、云端和混合分片，优先最短估计总耗时，忽略配置中的 `min_saving` 门槛。该模式比较整批预传和逐片上传。每个空闲执行槽按分片预计计算时间和传输耗时竞争分配，较快的机器可以承担更多分片。搜索优先考虑预计更早完成的分配，并按结果并行执行。普通清单沿用原选路规则。

数据传输可能影响选路时，规划先检查主机和空闲资源，再按方向采用最近 120 秒内成功实传的速率。必要时通过同一次 SSH 会话采样。采样使用随机数据，每个方向 256 KiB，受当前探测时限约束。采样失败的方向使用现有实测或配置速率。`probe.machines[].network` 报告速率及各方向来源。上传压缩时采用配置中按原始文件大小折算的上传速率。

`estimated_delivery_seconds` 是从规划到产物交付的预计总用时。选路比较测量完成后各方案的剩余用时。计划可在 `selected.optimality` 返回 `lower_bound_seconds`、`gap_seconds` 和 `model_optimal`。下界在当前估时、带宽和可用资源的固定分片模型内成立。搜索达到上限时保留最快的已知方案，并给出与下界的差距。缺少估时或评估仍在后台运行时，以实际返回的计划为准。负载、网络变化及脚本未声明的依赖会影响实际交付时间。

## 后台校准计算速度

用 `compute_submit` 提交真实任务，按已有授权传 `use_cloud=true`。服务负责探测、选路、并行执行和回传。`compute_plan` 提供预览，不执行样本。`uncalibrated_workers` 列出缺少分片实测估时、可能有提速空间的主机。

可安全中断重跑、可在本机执行的长任务，可在 `"optimize": "fastest"` 和 `"restart_safe": true` 的清单中加上代表性短样本。下例中的 `local_seconds` 是样本在本机可比环境下的实测时间。

```json
"calibration": {
  "argv": ["python3", "work.py", "--sample"],
  "local_seconds": 1.2,
  "timeout_seconds": 5
}
```

样本应使用与目标分片相同的计算实现及代表性输入，且可以在独立目录安全运行。`inputs` 可声明样本专用文件，与 `shared` 合计不超过 1 MiB。`timeout_seconds` 为 1 到 10 秒。服务先启动本机任务，在现有空闲容量、预算和探测窗口内，仅在缺少分片实测估时的候选主机上试跑。CUDA 实测见上文，不受预算限制。服务用样本耗时比估算同类分片并比较剩余交付时间。样本与完整分片的性能走势会受初始化成本和数据规模影响。对异构分片，优先按分片提供 `worker_seconds`。

样本比较不出更快的路线，或本机先完成时，服务继续交付本机结果。正常调度过程留在状态报告，样本结果见 `calibration.workers`。首检、配置和可用性变更仍通过 `notice` 提示。

## 校准并比较策略

用一份短、代表性的任务分别跑本地和指定的云主机。云端试跑仍受预估预算和任务超时限制。

```sh
python3 ./cloud_compute.py run sample.json
python3 ./cloud_compute.py run sample.json --allow-cloud --sample-worker my-compute
```

用结果校准 `speedup`、并发数、真实上传和回传耗时。把分片本地实测填入 `local_seconds`，把大产物实测填入 `output_mb`。比较正常生产规模下的总耗时，并核对成功结果是否一致。已有在线实例可以测热启动。评估临时租用时，把开机、环境就绪和分配实例的等待时间计入 `setup_seconds`，并以实际账单核算成本。

程序比较本地并发、单台云端和混合分配。估算包含准备、上传、计算与回传。若本机预计 40 分钟，配置 `min_saving: 0.8` 时，云端预计总耗时须低于 8 分钟。动态分批先保留各执行槽的计划队列。空闲槽比较原队列等待时间、计算时间与往返传输，只在预计更早完成且预算允许时接手其他槽队尾尚未领取的分片。每完成一个分片，都用该主机的实测耗时更新它后续分片的估时。每台主机只同步一次共享输入，分片传输可与其他槽的计算重叠。整批预传方案按原分配运行，适合一次传输更省时的输入。单个分片运行时应能从工作目录读取完整输入，需要边运行边接收输入的程序应切成可独立交付的微批次。缺少任一分片的本机耗时估计时，只会选择兼容的本地路线。预计费用用于选路，实例的租用、开关机和账单由平台和使用者处理。

调度前并行采集服务器负载，按运行中的本调度器分片、CPU 利用率、可用内存，以及 GPU 任务所需的 GPU 利用率和显存余量折减并发槽位。支持时另显示 GPU 计算进程数。外部任务的影响通过资源占用反映。按分片资源估算并发时，GPU 计入默认设备的容量，显式并发上限另行生效。本机上的 CLI 与 MCP 运行器在上传前共享预留，任务结束后释放。同一台主机请使用同一个 SSH 别名。容量估计仍基于调度时的负载快照。探测失败或没有空闲槽位的主机会从候选中排除。SSH 无法区分关机与线路不可达。已开始运行后若发现主机不可用，调度器保留已回传产物，只重新估算并分配确认尚未开始的分片。开工前的上传超时也按这条规则处理。`summary.json` 记录最初方案、重新分配的原因、阶段和最终状态。若所有兼容方案都不可用，相关分片标记为 `not_started`。

### 掉线与恢复

- **上传或回传时 SSH 断开**。调度器在操作时限内最多自动重连三次，从已收到的字节位置继续。上传完成后校验整份归档再解包。回传重连时核对已收到的前缀，前缀失效时自动从零回传，收齐后再交付。同一次任务换主机时，新主机需要接收完整输入。
- **云端启动或计算时 SSH 断开**。常规分片在云机后台执行，独立于 SSH 连接。重连沿用原令牌，已有执行时继续等待结果，尚未启动时可安全启动。设置 `restart_safe` 后参与本机竞速的云端尝试继续遵守竞速取消规则。
- **聊天掉线或 MCP 服务异常退出**。用原 `job_id` 调用 `compute_status`，可继续查看运行状态和产物。最终退出记录缺失时，MCP 使用已落盘的完整报告核对结果。恢复尝试在生成完整报告前失败时，仍可读取上一份报告。提交回执丢失时，沿用原 `request_id`。
- **自动重连耗尽**。执行状态未知时显示 `unknown`，确定已成功但回传失败时显示 `result_unavailable`。原云机工作目录会保留。`compute_status` 返回 `recoverable_shards` 时，用同一 `job_id` 调用 `compute_recover` 取回现有结果和继续未完成的回传，然后轮询状态。命令行使用 `python3 cloud_compute.py recover RUN_DIRECTORY --allow-cloud`，使用独立配置时沿用原 `--config`。

恢复依赖原云机工作目录和退出记录。`compute_recover` 只收集已经启动的云端分片，先前阻塞的后续阶段需要另行安排。主机或计算进程被终止后，从迭代中点继续计算需要脚本自身保存和读取检查点。

## 版权与许可

本项目采用 MIT 许可证。见 [LICENSE](LICENSE)。MCP 功能使用单独安装的 [MCP Python SDK](https://github.com/modelcontextprotocol/python-sdk/blob/main/LICENSE)，该 SDK 也采用 MIT 许可证。

## 开源项目参考

- Lucid Workflow 的项目规则、共享 Skill 与标准 MCP 分层，为代理接入和权限说明提供了参考。参考 [Lucid Workflow](https://github.com/Keye3Tuido/lucid-workflow)。
- GNU Parallel 的手册展示了 SSH 分片、`--basefile`、`--return` 和 `--joblog` 的组合。本项目采用相近的共享输入、逐片产物交付和即时落盘记录。参考 [GNU Parallel 教程](https://www.gnu.org/software/parallel/parallel_tutorial.html)。
- SkyPilot 的远端工作目录同步、日志与托管作业恢复适合管理更多云资源。本项目的第一版连接用户提供的 SSH 主机。参考 [SkyPilot](https://github.com/skypilot-org/skypilot)。
- rsync 的差量传输适用于多次重复上传大项目。当前运行内复用共享输入，为各片保留单独工作目录。参考 [rsync](https://github.com/RsyncProject/rsync)。
- sccache 为编译器提供共享缓存，适用于很多重复编译的任务，可配置在实际的编译命令中。参考 [sccache](https://github.com/mozilla/sccache)。

## 验证

```sh
PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -m unittest discover -s tests -v
```

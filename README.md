# Cloud Compute Skill

Cloud Compute Skill 用同一入口在本机、单台云主机或多台主机间安排脚本。执行前比较预计总耗时和费用。共享输入每台主机传一次，独立分片可选择预传全部输入或随分片滚动传输。运行时持续输出日志，每个分片完成后立即取回声明的文件。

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

登录时加载服务，异常退出由 `launchd` 重新拉起。客户端退出不停止服务。Agent 不需要执行运维命令。已提交的后台任务独立于 MCP 进程，服务重新上线后可按任务 ID 查询文件中的结果。停止 MCP 不会关闭云实例或取消已提交任务。

不使用共享服务时，可参照 `mcp.example.json` 让宿主直接启动 `mcp_server.py`。源码仓库中的示例位于 `examples/`。直接模式继续支持原有参数，连接随宿主生命周期退出。

### MCP 权限

- **查询**。`compute_probe` 读取本机配置。启动时提供 `--allow-probe` 后，代理可显式查询已配置主机，查询通过 SSH 运行硬件检测并返回配置。`--allow-cloud` 同时许可这类查询。状态和日志工具可读取该工作区的任务记录。
- **新主机与环境准备**。通过可重复的 `--allow-host ALIAS` 指定允许探测的新主机。用于登记和准备环境的主机也必须列在此名单。启动时加 `--allow-enroll` 才开放登记工具，且使用固定的主机配置文件。加 `--allow-setup` 才开放准备工具。`--read-only` 隐藏这两项写入能力。环境准备命令使用对应的 SSH 账户，可更改该账户有权访问的远端文件。只在受信工作区启用准备工具，并使用项目确认的配方。主机发现和环境准备权限独立于任务上传权限。
- **提交**。服务默认提供 `compute_submit`。以 `--read-only` 启动时，仅注册查询和规划工具。服务用启动账户的权限执行受信清单中的命令。工作区路径限制清单来源，任务进程继承系统账户可用的权限。只向受信代理开放提交能力。
- **上传与远端执行**。服务启动参数须包含 `--allow-cloud`，调用方还须为本次提交传 `use_cloud=true`。只向主机配置中选出的 SSH 目标传送任务清单声明的文件。远端命令使用 SSH 别名对应的账户和权限。

任务在 `.cloud-compute-results/mcp/` 保留日志、状态及产物。每次发起 MCP 提交时生成一个新的 UUID，传入其 32 位小写十六进制 `request_id`。该值也是 `job_id`。响应丢失后，可用它直接调用 `compute_status`，或以相同参数和相同 ID 重试。服务复用已有记录，不再启动任务。工作区中的旧任务 ID 仍可查询。共享服务允许当前系统账户上的宿主连接。工作区限制清单和数据的位置，所提交的程序运行权限由系统账户决定。共享服务的远端探测和上传分别由 `install --allow-probe` 和 `install --allow-cloud` 启用。每次上传仍需显式传入 `use_cloud=true`。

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

### 打开服务器管理面板

可以对加载了本项目规则的本地 AI 说「我想自己配置一台算力服务器」或「打开服务器管理」，由 AI 打开登记表单或服务器列表。提出接入请求时如果还没提供代办所需的连接配置，也会打开表单。明确委托并提供配置时，AI 可按授权代办接入。

在项目目录运行下列命令也可打开服务器列表。面板仅监听本机，按 `Ctrl+C` 关闭。

```sh
python3 cloud_compute.py hosts dashboard
```

加 `--register` 可直达登记表单。加 `--no-open` 可只获取打开地址。安装后的入口是 `python3 ~/.agents/skills/cloud-compute-skill/cloud_compute.py hosts dashboard`。

面板按服务器展示 SSH 可达性、硬件、运行环境、配置的上下行速率和调度参数。登记支持 `ssh user@server`、`ssh -p 2222 user@server`、`ssh -l user server` 和本机已有的 SSH 别名。面板先验证公钥登录，再用本次输入的密码安装并验证公钥。密码仅用于本次尝试。勾选信任首次出现的主机密钥前，请确认服务器身份。

授权失败时记录保留为待验证。需要 AI 接手时，用 `hosts list` 的 `inactive` 获取别名、原因和已有参数。按需由用户在 SSH 提示中完成认证，随后用 `hosts inspect` 检查环境、用 `hosts add` 补齐调度参数。授权、环境检查和参数都齐备后，启用的服务器才可以参与调度。停用和删除影响后续调度，删除仅移除本机记录和面板生成的连接别名。

### 使用命令行接入

为待执行的耗时任务直接用 `compute_plan` 或 `python3 cloud_compute.py plan`，探测由选路程序按需发起。会话首次评估传 `first_check=true` 或 `--first-check`。实际评估云端方案时，程序复用同次探测生成 `notice`，在首次评估、配置变化或可用状态变化时返回。主动查询服务器可用性用 `compute_check` 或 `python3 cloud_compute.py check`。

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

省略 `--allow-cloud` 时只考虑本机。`plan` 读取清单，测量已声明输入的大小，再按本机可用资源、任务估时和服务器配置比较路线。有提速空间时才通过 SSH 实测连接耗时和服务器当前可用容量。上传、回传按文件大小、配置中的上下行速率及测得的 SSH 开销估算。缺少估时且本机可运行时优先本机。显式 `--sample-worker` 或本机无法执行的任务仍可按授权探测。`run` 在独立工作目录运行每片，脚本依赖的代码和输入以相对路径显式列出。输入和产物为普通文件，目录产物可以由脚本先打包。`requires` 可限制机器能力，例如 `["cuda"]`。能力标签由用户声明，脚本应检查实际是否使用 CUDA。

清单可声明 `"restart_safe": true`。仅在分片允许中途终止并从头重跑、写入仅限分片工作目录、子进程留在同一进程组时使用。`run --allow-cloud` 或获准的 `compute_submit` 会先从本机开始，同时评估云端。预计切换后剩余任务能更早完成且达到 `min_saving` 时，调度器结束本机未完成的进程组，再按新路线运行待完成分片。已完成的产物保留。若本机先完成，调度器取消尚未结束的探测。提交返回的 `plan` 是起始路线，实际切换和各分片执行位置记录在最终报告内。

选路报告的 `planning_seconds` 记录规划耗时。比较云端收益时也计入已花费的远端探测时间 `remote_probe_seconds`。运行结果的 `total_seconds` 包含该次运行的规划、执行和回收。对比策略时，如果先单独生成计划或通过 MCP 提交，还要把对应请求及等待结果的时间计入端到端实测。

有可行本机方案时，探测最多使用预计提速空间，且不超过本机估时的四分之一。MCP 的规划、提交和执行可复用同一清单及配置下 5 秒内的完整硬件观测。执行时重新计算可用槽位和预留，并在建立远端工作目录的同一次连接内复核当前容量。容量下降到不足时，在上传前改选路线。

实时日志和完成事件写往标准错误。每次运行在 `.cloud-compute-results/run-*` 保存产物和 `summary.json`，也可传 `--output` 更改目录。`command_seconds` 含启动命令的开销，云端还含该次 SSH 开销。每片完成后立即在 `.status/` 保存退出码、产物路径、耗时与错误信息。脚本可用行缓冲或主动刷新来及时显示进度。`timeout_seconds` 限制命令时长。规划排除预计命令时长达到限制的安排。若动态取批不能满足所有主机的时限约束，则按可行的固定分配执行。省略该字段时取 1,800 秒与两倍本机估时中的较大值。

## 校准并比较策略

用一份短、代表性的任务分别跑本地和指定的云主机。云端试跑仍受预估预算和任务超时限制。

```sh
python3 ./cloud_compute.py run sample.json
python3 ./cloud_compute.py run sample.json --allow-cloud --sample-worker my-compute
```

用结果校准 `speedup`、并发数、真实上传和回传耗时。把分片本地实测填入 `local_seconds`，把大产物实测填入 `output_mb`。比较正常生产规模下的总耗时，并核对成功结果是否一致。已有在线实例可以测热启动。评估临时租用时，把开机、环境就绪和分配实例的等待时间计入 `setup_seconds`，并以实际账单核算成本。

程序比较本地并发、单台云端和混合分配。估算包含准备、上传、计算与回传。若本机预计 40 分钟，配置 `min_saving: 0.8` 时，云端预计总耗时须低于 8 分钟。动态分批先保留各执行槽的计划队列。空闲槽比较原队列等待时间、计算时间与往返传输，只在预计更早完成且预算允许时接手其他槽队尾尚未领取的分片。每台主机只同步一次共享输入，分片传输可与其他槽的计算重叠。整批预传方案按原分配运行，适合一次传输更省时的输入。单个分片运行时应能从工作目录读取完整输入，需要边运行边接收输入的程序应切成可独立交付的微批次。缺少任一分片的本机耗时估计时，只会选择兼容的本地路线。预计费用用于选路，实例的租用、开关机和账单由平台和使用者处理。

调度前并行采集服务器负载，按运行中的本调度器分片、CPU 利用率、可用内存，以及 GPU 任务所需的 GPU 利用率和显存余量折减并发槽位。支持时另显示 GPU 计算进程数。外部任务的影响通过资源占用反映。按分片资源估算并发时，GPU 计入默认设备的容量，显式并发上限另行生效。本机上的 CLI 与 MCP 运行器在上传前共享预留，任务结束后释放。同一台主机请使用同一个 SSH 别名。容量估计仍基于调度时的负载快照。探测失败或没有空闲槽位的主机会从候选中排除。SSH 无法区分关机与线路不可达。已开始运行后若发现主机不可用，调度器保留已回传产物，只重新估算并分配确认尚未开始的分片。开工前的上传超时也按这条规则处理。`summary.json` 记录最初方案、重新分配的原因、阶段和最终状态。若所有兼容方案都不可用，相关分片标记为 `not_started`。

运行中断且无法确认退出状态时，分片标记为 `unknown`。已确认命令成功但回传失败时，分片标记为 `result_unavailable`。两种情况下都保留远端工作目录供核查。确认可安全重跑之后，可用 `run JOB.json --job ID` 或 MCP 的 `jobs` 参数只选择相关分片。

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

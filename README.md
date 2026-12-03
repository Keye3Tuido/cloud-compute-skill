# Cloud Compute Skill

Cloud Compute Skill 用同一入口在本机、单台云主机或多台主机间安排脚本。执行前比较预计总耗时和费用。共享输入每台主机传一次，独立分片可选择预传全部输入或随分片滚动传输。运行时持续输出日志，每个分片完成后立即取回声明的文件。

## 接入代理

从 [GitHub Releases](https://github.com/Keye3Tuido/cloud-compute-skill/releases/latest) 下载 `cloud-compute-skill.skill`，将其作为 ZIP 解压。以下命令也适用于克隆仓库后的目录。

在项目目录运行 `python3 install_skill.py`，将 Skill 链接到 `~/.agents/skills/cloud-compute-skill`。各代理按自己的方式加载共享 Skill。项目级规则可从 [AGENTS.md](AGENTS.md) 接入，Skill 与 CLI 可独立使用。

需要 MCP 时，创建 Python 3.10+ 虚拟环境并安装依赖。宿主通过标准输入输出协议启动服务。将 [MCP 配置示例](mcp.example.json) 中的路径替换成实际绝对路径，并按宿主的配置格式注册。`--workspace` 指向运行任务的受信工作区，`--config` 可省略并使用默认主机配置。

```sh
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-mcp.txt
```

| MCP 工具 | 参数与用途 |
| --- | --- |
| `compute_probe` | 默认只查询本机。用 `include_remote=true` 同时查询配置中的主机。 |
| `compute_host_list` / `compute_host_inspect` | 列出获准探测的主机。指定 `host` 检查连接、系统和工具。`required` 可传入需检查的可执行文件名。 |
| `compute_host_enroll` | 检查主机后写入指定的算力配置。`estimates` 提供测速、价格和可选标签等字段。 |
| `compute_host_prepare` | 指定 `host` 及工作区内的 `recipe` 相对路径，运行环境检查与必要的准备步骤。 |
| `compute_plan` | 传入工作区内的 `manifest` 相对路径，比较预计耗时和费用。`check_hosts=true` 可排除探测失败的候选主机。 |
| `compute_submit` | 使用与规划相同的参数提交后台任务，返回 `job_id`。`jobs` 可指定分片。 |
| `compute_status` | 按 `job_id` 读取任务状态、已完成分片和本地产物路径。 |
| `compute_logs` | 按 `job_id` 和字节偏移读取日志。下一次查询传回 `next_offset`，直到 `eof` 为真。 |

### MCP 权限

- **查询**。`compute_probe` 读取本机配置。启动时提供 `--allow-probe` 后，代理可显式查询已配置主机，查询通过 SSH 运行硬件检测并返回配置。`--allow-cloud` 同时许可这类查询。状态和日志工具可读取该工作区的任务记录。
- **新主机与环境准备**。通过可重复的 `--allow-host ALIAS` 指定允许探测的新主机。用于登记和准备环境的主机也必须列在此名单。启动时加 `--allow-enroll` 才开放登记工具，加 `--allow-setup` 才开放准备工具。`--read-only` 隐藏这两项写入能力。环境准备命令使用对应的 SSH 账户，可更改该账户有权访问的远端文件。只在受信工作区启用准备工具，并使用项目确认的配方。主机发现和环境准备权限独立于任务上传权限。
- **提交**。服务默认提供 `compute_submit`。以 `--read-only` 启动时，仅注册查询和规划工具。服务用启动账户的权限执行受信清单中的命令。工作区路径限制清单来源，任务进程继承系统账户可用的权限。只向受信代理开放提交能力。
- **上传与远端执行**。服务启动参数须包含 `--allow-cloud`，调用方还须为本次提交传 `use_cloud=true`。只向主机配置中选出的 SSH 目标传送任务清单声明的文件。远端命令使用 SSH 别名对应的账户和权限。

任务在 `.cloud-compute-results/mcp/` 保留日志、状态及产物。使用同一工作区重新连接后，可以继续按原任务 ID 查询。项目以本地 `stdio` 运行，服务由代理宿主启动，不需要部署网络服务。

## 版本更新

从 `v0.2.0` 起，遵循本项目使用规则的代理会在每个会话首次使用 Skill 时执行更新命令。关闭宿主或无人调用时，需要由宿主安排触发。也可手动运行下列命令。

```sh
python3 ~/.agents/skills/cloud-compute-skill/update_skill.py check
python3 ~/.agents/skills/cloud-compute-skill/update_skill.py apply
```

`check` 查询版本。`apply` 查询后仅在有新版时下载，核对下载地址、SHA-256、包结构和版本，然后原子切换共享链接。旧目录保留，更新结果中的 `previous_path` 指向上一版。算力配置和已有任务仍留在原位置。引用共享路径的 MCP 客户端在重启服务后加载新版。自定义 Skill 目录时，为更新命令加 `--skills-dir`。

`v0.1.0` 的安装包没有更新脚本。首次迁移时，从 GitHub Releases 下载并解压 `v0.2.0` 或后续安装包，在解压目录运行 `python3 update_skill.py apply`。它会识别旧安装并更新原共享入口。Git 工作目录仍可按平常的 Git 流程维护。

## 接入机器

本机需要 Python 3.9+ 和 OpenSSH。已开机的云实例可通过用户已有的 SSH 配置接入。新端点可将平台提供的主机、用户名、端口和身份文件写入 `~/.ssh/config`。首次连接先核对已知主机指纹并确认 SSH 能免交互登录。脚本沿用本机 SSH 密钥、认证代理及已知主机配置。

```sshconfig
Host my-compute
    HostName YOUR_HOST
    User YOUR_USER
    Port YOUR_PORT
    IdentityFile ~/.ssh/YOUR_KEY
    IdentitiesOnly yes
```

用 `hosts list` 查看 SSH 配置内尚未登记为算力的别名。`hosts inspect` 只连接指定主机，即使远端没有 Python 也会检查系统、架构、工作目录与必需命令。Python 可用时还会读取 CPU、内存、GPU 等信息。`--require` 可重复指定任务所需的命令。版本与功能使用环境配方中的检查命令，例如 `nvcc --version` 或脚本自身的 CUDA 检查。

```sh
python3 cloud_compute.py hosts list
python3 cloud_compute.py hosts inspect my-compute --require gcc
python3 cloud_compute.py hosts prepare my-compute setup.example.json
python3 cloud_compute.py hosts add my-compute --speedup 2.5 --up-mbps 80 --down-mbps 120 \
  --price-per-hour 1.9 --slots 4
```

环境配方由项目提供。参照 `setup.example.json`，给 `check` 写检查命令，给 `setup` 写安装或配置命令。每条命令用参数数组表示。检查通过时直接返回。检查缺失时依序执行准备命令，随后重跑检查并报告结果。命令从 SSH 登录目录开始，同一步内需切换目录时可使用受信配方中的 `sh -c`。需要系统软件、CUDA 驱动或管理员权限时，使用有相应权限的账户和明确的安装命令。需要密码、多因素登录或交互提权的步骤由用户通过正常 SSH 会话完成。

`hosts add` 先复检基础运行环境，再写入当前配置。先按代表性任务校准速度和传输，按实际报价填写价格。也可将 `profile.example.json` 复制到 `~/.config/cloud-compute-skill/profile.json`，替换示例值。也可以按任务使用 `--config` 指定另一份配置。`hosts` 可包含多个平台，每个别名唯一，所有价格使用同一种货币。示例数值用于展示格式。

| 配置 | 含义 |
| --- | --- |
| `local_slots` / `slots` | 同时运行的独立作业数。编译脚本本身使用多核时，应计入每片的 CPU、内存或显存需求。 |
| `tags` / `local_tags` | 已验证的环境能力，例如 `cuda`、`linux`、`macos`、`xcode`。 |
| `speedup` | 代表性分片在本机与这台主机上的耗时比，例如本机 30 秒、云端 12 秒填 `2.5`。云端更慢可填小于 `1` 的值。 |
| `up_mbps` / `down_mbps` | 从本机到该实例的有效上传和下载速度，单位 Mbps。压缩打开时填按原始文件大小计算的有效吞吐。 |
| `setup_seconds` / `transfer_seconds` | 远端固定准备时间 / 单次传输固定开销，单位秒。 |
| `price_per_hour` / `up_price_per_gb` / `down_price_per_gb` / `fixed_cost` | 实例小时价、上传和下载每 GB 单价、每次任务固定成本。后 3 项默认 0。 |
| `dynamic` | 设为 `true` 时，云端方案使用滚动传输，独立分片可由多个执行槽动态领取。默认同时比较整批预传与滚动传输。 |
| `budget` / `min_saving` | 单次预计费用上限，以及有本地基线时的最低预测节省比例。默认分别为 0 和 0.2。要只接受预计节省超过 80% 的云计划，可设为 `0.8`。 |
| `work_root` / `operation_timeout` / `compress` | 已存在的远端临时目录父路径，默认远端家目录。单次 SSH 文件操作超时默认 300 秒。输入 tar 可选 gzip 压缩，默认关闭。 |

### 查询本机与服务器

```sh
python3 ./cloud_compute.py probe --remote
```

输出带采集时间、可达性、操作系统、架构、CPU 型号与配额、内存、可检测 GPU 和负载。配置多个 `hosts` 后会并发查询。操作系统或驱动未返回的字段使用 `null` 或空列表。容量可用于核对配置中的执行槽，速度比仍应从代表性任务实测。为 `plan` 或 `run` 加 `--check-hosts` 可在决策前过滤探测失败的主机。

## 执行现有脚本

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

省略 `--allow-cloud` 时只考虑本机。`plan` 读取清单并测量已声明输入的大小。`run` 在隔离的临时目录运行每片，脚本依赖的代码和输入以相对路径显式列出。输入和产物为普通文件，目录产物可以由脚本先打包。JSON 的 `requires` 字段可限制机器能力，例如 `["cuda"]`。能力标签由用户声明，运行时是否实际使用 CUDA 要由脚本检查。

实时日志和完成事件写往标准错误。每次运行在 `.cloud-compute-results/run-*` 保存产物和 `summary.json`，也可传 `--output` 更改目录。`command_seconds` 含启动命令的开销，云端还含该次 SSH 开销。每片完成后立即在 `.status/` 保存退出码、产物路径、耗时与错误信息。脚本可用行缓冲或主动刷新来及时显示进度。

## 校准并比较策略

用一份短、代表性的任务分别跑本地和指定的云主机。云端试跑仍受预估预算和任务超时限制。

```sh
python3 ./cloud_compute.py run sample.json
python3 ./cloud_compute.py run sample.json --allow-cloud --sample-worker my-compute
```

用结果校准 `speedup`、并发数、真实上传和回传耗时。把分片本地实测填入 `local_seconds`，把大产物实测填入 `output_mb`。比较正常生产规模下的总耗时，并核对成功结果是否一致。已有在线实例可以测热启动。评估临时租用时，把开机、环境就绪和分配实例的等待时间计入 `setup_seconds`，并以实际账单核算成本。

程序比较本地并发、单台云端和混合分配。滚动分片被选中时，已就绪的本机和多台主机共享队列，空闲槽优先领取预计较长的未开始分片。每台主机只同步一次共享输入，分片传输可与其他槽的计算重叠。整批预传方案按原分配运行，适合一次传输更省时的输入。单个分片运行时应能从工作目录读取完整输入，需要边运行边接收输入的程序应切成可独立交付的微批次。缺少任一分片的本机耗时估计时，只会选择兼容的本地路线。预计费用用于选路，实例的租用、开关机、账单与中断恢复由平台和使用者处理。连接中断后，已下载的分片保留在本机。确认任务可以安全重跑后，使用 `run JOB.json --job ID` 或 MCP 的 `jobs` 参数仅执行失败片。远端 SSH 中断后的进度恢复由脚本或平台处理。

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

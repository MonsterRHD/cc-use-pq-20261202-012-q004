# 农场遥测可信接收与审计

采集端按预约观测试段回传合成观测帧。中心核对采集端登记、材料代次、时段、序号和观测量范围。同一采集流的乱序帧暂存，只有连续确认后才进入可供报告使用的观测表。发现合法签章下的冲突时，该时段停止新增确认。错过截止的待收帧保留拒收依据。本项目用于安全接收和审计合成读数。

## 环境与使用

Node.js 22.23.4，使用原生 SQLite、HTTP 和密码库，业务运行无需第三方依赖。

```sh
npm test
npm run build
npm run demo
npm run demo:partition
node src/cli.js help
```

`npm run demo:partition` 用本地合成时段、标签与本机回环请求，演示一次分区调整的完整办理：旧帧先送达、调整后用原签章补送待收件且重复不重确认、为跨越生效点的帧补充范围说明、发布分区结算并通过账本核查。

演示启动本机回环 HTTP 服务，通过真实请求提交乱序帧，再补齐、结束观测试段并发布报告。独立验证可追溯到原始帧及报告截面。

管理员使用 `key` 与 `init` 生成私有中心材料和账本，以 `operate` 办理登记。输入为规范 JSON（可由 `src/contract.js` 中 canonical 函数生成）。管理员运行的目录应由本机账号独占，中心材料不得交给采集端。

- `add-plot` 接收 plot、label。 `add-source` 接收 source、plot、label、material（32 字节独立合成登记材料的十六进制表示）。
- `open-assignment` 接收 assignment、source、starts、ends、channels、expected。时间用整数 Unix 秒；预期帧数 1 至 180。支持 air-index、soil-index、light-index 三种合成量，允许范围为 0 至 1000。观测时段是左闭右开，等待补收最长到时段结束后 120 秒。
- 本机 `serve` 仅开放 `POST /intake`，使用规范 JSON 和 HMAC 身份绑定。 `outbox` 根据源登记配置提交，配置含 source、epoch、assignment、material、receiptMaterial。最后一项由管理员执行 `receipt-key` 取得的 Ed25519 公钥。每帧含完整范围、观测时刻、序号及前序包摘要。采集端验证中心回执，只有实际接收状态成立才在本机标记确认。中断后可以重送帧或用 `outbox bind` 导入原帧的合法确认。
- `lane`、`packets`、`observations`、`quality`、`monitor` 和 `diagnose` 提供管理端发现缺失与乱序的查询。 `review-anomaly` 保存复核意见，不把曾经冲突的链恢复为可信。
- 季节内的管理分区调整是只增不改的审核记录：`adjust-partition` 接收 `adjustment`、`plot`（被划分的原观测区）、`effective`（生效 Unix 秒）、`label`、`reason` 与 `parts`（新登记分区 `{plot,label}` 列表，分区须先用 `add-plot` 登记）。调整只记录“原区 → 新分区”的界线并写入哈希账本，绝不改写既有 `sources.plot` 或 `assignments.plot`，因此旧报告仍按当时界线独立核查。
- 归属一律按观测时刻而非送达时刻切分：原跨越时段中 `stamp < effective` 的已确认帧明确归原区；`stamp >= effective` 的帧先列为 `awaiting-scope` 归属待核，不进入任何分区合计。管理员用 `attribute-scope`（`claim`、`adjustment`、`assignment`、`seq`、`plot`、`note`）为具体已接受帧补充绑定帧摘要的可信范围说明，说明只能指向本次调整登记的分区、每帧不可重复，且生效点之前的观测不允许改挂。
- 新分区的后续采集必须使用新分区下 `add-source` 登记的独立材料与 `open-assignment` 时段（采集端配置相应更换）；旧材料签章无法通过新时段的身份核对，也不能把旧时段帧改路由到新区。旧发件箱可在调整后继续用原真实签章补送待收件，重复帧只返回既有回执，不会重复确认观测。
- `partitions` 列出调整；`partition`（别名 `partition-view`/`partition-changes`）返回一次调整前后的时段与界线关系、按生效点两侧的观测计数、已接收帧、在途 `waiting` 帧、拒收、归属待核帧、范围说明与已发布结算。`partition-settlement` 预览结算截面（别名 `settlement-preview`），`publish-settlement` 凭 `expectChecksum` 发布不可变、带修订承接的结算（别名 `publish-partition`/`settle-partition`），`settlements`/`settlement` 查询，`settlement-proof`/`verify-settlement` 核对中心签章。结算只合计归属明确且链依据完整（无合法签章冲突）的观测，并单独列示无法归属部分与在途/缺口；`reconciliation.tied` 保证每一已接受帧恰好归入原区、某新区或待核之一。
- `preview` 接收 plot、starts、ends。报告必须覆盖完整观测窗，所有预期帧及对应的有效观测量都实际接收，且时段已经封闭。 `publish-report` 使用同样范围和 expectChecksum，报告改变后必须重新预览；已有报告可用 prior 关联。报告撤下或之后状态变化不破坏原有签章事实。
- `historical-report` 按原发布截点重放；`report-bundle` 生成可独立核验的报告及可找到的单帧签章回执。一份离线证明只能证明其给出的证据，离线时不能证明此刻报告未撤下。 `inspect` 独立对照权威记录、接收链与物化观测。 `freeze` 生成私有 SQLite 快照及独立签章清单，`verify-copy` 验证独立快照。
 
所有读数与标识都是本地合成样本。HTTP 接收面限本机回环，消息签章校验真实性和完整性。采集端 HMAC 材料及中心数据库必须由私有路径保护。报告与账本是独立用途，账本快照含内部数据和登记材料，只提供给系统管理员。

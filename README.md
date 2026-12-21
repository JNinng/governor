# governor

通用客户端自适应流控库（Go）。感知拒绝、延迟、在途、指令等反馈信号计算压力指数 S，
输出连续、概率式的抑制因子 α，再翻译为丢弃、缩批、延迟三种控制动作。

它是流量调节器，不是熔断器：没有全开/全关状态机，抑制强度连续可调；探测开启时
（默认 2%，`WithProbeRatio(0)` 可关闭，关闭后深度抑制可逼近全丢）放行率恒大于零；
被抑制的请求以 `ErrSuppressed` 快速失败，降级方式由业务决定
（[ADR-0002](docs/adr/0002-flow-control-only-no-breaker.md)）。
理论设计见 [docs/desc.md](docs/desc.md)。

## 安装

```bash
go get github.com/jninng/governor
```

要求 Go 1.25+（埋点侧依赖 `log/slog` 与 [OpenTelemetry](https://opentelemetry.io) 指标 API，
见[埋点](#埋点opentelemetry-指标--slog-日志)）。

## 快速上手

用法三条：

1. 一个下游目标建一个 `Governor`（无全局单例）；
2. 用 `governor.Do` 包住远端调用，耗时与成败自动记入反馈；
3. 过载时 `Do` 返回 `ErrSuppressed`，在业务侧降级（兜底值、缓存或报错）。

```text
governor.Do(ctx, g, op)
 ├── 放行 → 执行 op → 自动 Record(成败+耗时) → 更新 S 与 α
 └── 丢弃 → 返回 ErrSuppressed → 业务自行降级
     α = clamp(S/(S+C), 0, 1)：S 越大丢得越狠，探测放行维持反馈样本
```

### 示例一览

四个可运行示例：

| 示例 | 演示重点 | 运行 |
|---|---|---|
| [minimal](example/minimal/main.go) | 最小闭环：一个延迟信号 + `Do` + 降级分支 | `go run ./example/minimal` |
| [bff](example/bff/main.go) | 业务场景：晚高峰劣化 → 本地缓存兜底 | `go run ./example/bff` |
| [http](example/http/main.go) | 真实 `http.Client` 调用 + slog 日志与降级统计 | `go run ./example/http` |
| [wait](example/wait/main.go) | 策略三延迟执行：等待随压力阶梯升降，零丢弃 | `go run ./example/wait` |

### 复制即跑的最小示例

最短完整实现，模拟下游第 6 次请求起过载（响应 300ms，目标 100ms）。
完整程序见 [example/minimal/main.go](example/minimal/main.go)，`go run ./example/minimal` 直接运行：

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jninng/governor"
)

func main() {
	// 1) 感知什么：响应时长超过 100ms 视为压力（EWMA 平滑，β 默认 0.4）
	sig, err := governor.NewLatencySignal(governor.WithLatencyTarget(100 * time.Millisecond))
	if err != nil {
		panic(err)
	}

	// 2) 建流控器：一个下游目标一个实例；C=1 表示 S=C 时抑制一半流量
	g, err := governor.New(governor.WithSignals(sig))
	if err != nil {
		panic(err)
	}

	// 模拟一个会过载的下游：第 6 次请求起响应 300ms
	slow := false
	remote := func(ctx context.Context) (string, error) {
		if slow {
			time.Sleep(300 * time.Millisecond)
		}
		return "远端数据", nil
	}

	for i := 1; i <= 12; i++ {
		if i == 6 {
			slow = true // 下游开始过载
		}
		v, err := governor.Do(context.Background(), g, remote)
		switch {
		case errors.Is(err, governor.ErrSuppressed):
			fmt.Printf("请求 %2d  被抑制 → 兜底值   α=%.2f\n", i, g.Suppression())
		case err != nil:
			fmt.Printf("请求 %2d  远端错误: %v\n", i, err)
		default:
			fmt.Printf("请求 %2d  OK  %s   α=%.2f\n", i, v, g.Suppression())
		}
	}
}
```

真实运行输出（概率丢弃，每次略有差异）：

```text
请求  1  OK  远端数据   α=0.00
请求  5  OK  远端数据   α=0.00
请求  6  OK  远端数据   α=0.44      ← 下游开始变慢，首个 300ms 采样抬升压力
请求  7  被抑制 → 兜底值   α=0.44
请求  8  OK  远端数据   α=0.60      ← α 随 EWMA 爬升
请求 10  被抑制 → 兜底值   α=0.60
请求 11  OK  远端数据   α=0.64
请求 12  被抑制 → 兜底值   α=0.64   ← 稳定趋向 2/3（300ms 过载 → S=2 → α≈0.67）
```

（中间行省略，完整输出以实际运行为准。）

从输出可以看到：健康期 α 为 0，所有请求照常发出，库接近透传；下游过载后 α
跟随反馈爬升，收敛位置与过载程度匹配，不需要配置任何阈值；被抑制的请求走
`ErrSuppressed` 分支返回兜底值，降级逻辑在业务侧，库只负责快速失败。

### 业务场景示例：晚高峰的用户服务调用

`go run ./example/bff`（[example/bff/main.go](example/bff/main.go)）：
商品页 BFF 调用户服务取昵称，平时响应 80ms，晚高峰劣化到 500ms（目标 100ms）。
被抑制的请求不会发出，业务回本地缓存兜底（概率丢弃，每次运行略有差异）：

```text
请求  1  远端OK  用户服务实时昵称   α=0.00   ← 平峰：α=0，接近透传
请求  6  远端OK  用户服务实时昵称   α=0.70   ← 晚高峰首个 500ms 采样，压力抬升
请求  7  远端OK  用户服务实时昵称   α=0.77
请求  8  降级→本地缓存昵称   α=0.77   ← 概率丢弃开始命中：请求没发出去
请求  9  远端OK  用户服务实时昵称   α=0.79
请求 12  降级→本地缓存昵称   α=0.79   ← 稳定趋向 0.8（500ms = 5×目标 → S=4 → α=4/5）
```

（中间行省略，完整输出以实际运行为准。）

对应真实业务里接口变慢但不报错的情况（P99 劣化、队列堆积），延迟信号先于错误
起作用；α 收敛到的位置由过载程度（实际延迟是目标的几倍）决定，不需要人工设阈值。

### 真实 HTTP 示例

`go run ./example/http`（[example/http/main.go](example/http/main.go)）换用真实
网络栈：本地起一个响应 250ms 的"过载服务"（目标 100ms），`governor.Do` 包住
`http.Client` 调用。示例同时演示日志的接入方式（`WithLogger` 注入 `*slog.Logger`，
以 Info 阈值只出状态跃迁日志），结束时汇总放行与降级统计：

```bash
go run ./example/http
```

```text
time=2026-08-15T23:48:52.437+08:00 level=WARN msg="governor: suppression started (alpha went above 0.5)" pressure=1.520119 suppression=0.6031933412668211 driver_signal=latency driver_pressure=1.520119
  1  OK  remote-payload   α=0.60
  2  OK  remote-payload   α=0.60
  3  OK  remote-payload   α=0.60
  ...

合计: 放行 22，被抑制（走降级）38，最终 α=0.60
```

## 三种控制动作速查

| 场景 | 动作 | 关键调用 |
|---|---|---|
| 接口请求（可容忍部分丢失） | 概率丢弃 | `Do`（或 `Allow` 两段式） |
| 批量写入（不能丢，可减量） | 缩小批次 | `BatchSize` + `Begin` + `Record` |
| 后台任务（可延迟） | 延迟执行（不丢弃） | `Wait` + `Record` |

各策略的语义、公式、参数约束、指标与日志逐项参考见
[docs/strategies.md](docs/strategies.md)（策略与参数手册）。

#### ① 概率丢弃（接口请求）

```go
v, err := governor.Do(ctx, g, func(ctx context.Context) (string, error) {
	return callRemote(ctx) // ← 替换为你的远端调用
})
if errors.Is(err, governor.ErrSuppressed) {
	return fallbackValue, nil // 过载被本地丢弃：在此降级
}
```

需要在决策与执行之间插入逻辑时，用两段式（`Do` 内部即此组合）：

```go
dec := g.Allow()
if !dec.Allowed() {
	return fallbackValue, nil
}
v, err := callRemote(ctx)
dec.Record(err) // 耗时自 Allow 起自动计算，幂等
```

#### ② 缩小批次（批量写入）

```go
n := g.BatchSize()                                 // 深度抑制也不低于 B_min，反馈不断流
dec := g.Begin()                                   // 起表；批量场景不做丢弃判定
err := myPipeline(ctx, items[:min(n, len(items))]) // ← 替换为你的批量写入
dec.Record(err)                                    // 整批耗时与成败自动计入反馈
```

#### ③ 延迟执行（后台任务，只延后不丢弃）

```go
for {
	dec := g.Wait(ctx) // 睡 T_base×α 后继续；α=0 时不等待
	err := mySync(ctx) // ← 替换为你的同步操作
	dec.Record(err)
}
```

完整示例：`go run ./example/wait`（[example/wait/main.go](example/wait/main.go)）。
场景是后台同步任务，下游依次经历 600ms、1100ms、200ms 三档耗时（目标 500ms）：
等待随压力上升，下游恢复后一两次采样即归零，12 次执行全部发出、无一被丢弃。
日志与 http 示例相同，Info 阈值下只出低频状态跃迁（`INFO wait engaged` /
`WARN suppression started` / `INFO suppression stopped` / `INFO wait released`），
`wait changed` 明细为 Debug 级，排查时把 Level 调到 Debug 即可看到：

```text
第  4 次  等待  334ms │ 执行 1100ms │ α=0.44
time=...level=WARN  msg="governor: suppression started (alpha went above 0.5)" pressure=1.04 suppression=0.51 driver_signal=latency driver_pressure=1.04
第  5 次  等待  889ms │ 执行 1100ms │ α=0.51   ← α 上穿 0.5，WARN 跃迁
第  6 次  等待 1020ms │ 执行 1100ms │ α=0.53   ← 深度过载：阶梯式收敛
（……中略……）
第  9 次  等待 1087ms │ 执行  200ms │ α=0.10   ← 下游已恢复，EWMA 滞后一次
time=...level=INFO  msg="governor: suppression stopped (alpha reached 0)" pressure=0 suppression=0 driver_signal="" driver_pressure=0
第 10 次  等待  209ms │ 执行  200ms │ α=0.00   ← α 归零，INFO 跃迁
第 11 次  等待    0ms │ 执行  200ms │ α=0.00   ← 归零，全速运行
```

## 信号与参数选型速查

动作的选择取决于业务能否容忍丢失、减量或延迟（见上表）；感知什么、参数怎么调，
参考下面两张表。

### 选哪个信号

| 信号 | 过载怎么看出来 | 适用场景 | 关键参数（默认） |
|---|---|---|---|
| `RejectionSignal`（场景 A） | 滑窗失败率超 1/K | 下游**显式拒绝**：HTTP 429/503、RPC 错误 | `WithRejectionK` 2.0（容忍 50% 失败）、`WithRejectionWindow` 90s |
| `LatencySignal`（场景 B） | EWMA 耗时超目标值 | 下游**变慢但不报错**：P99 劣化、写入堆积 | `WithLatencyTarget` 200ms、`WithLatencyBeta` 0.4、`WithLatencyWindow` 90s |
| `ConcurrencySignal`（内置） | 在途 / 队列深度超 N_target | **本地过载**：在途打满、队列堆积 | `WithConcurrencyTarget` 100 |
| `DirectiveSignal`（内置） | 下游下发等待指令 | **显式指令**：429 + `Retry-After`、gRPC `RetryInfo` | `WithDirectiveScale` 1s |
| 多信号组合 | 取最差值，任一维度过载即抑制 | 错误与变慢互为前兆（推荐默认） | — |
| 自定义 `Signal` | 任意口径 | 内置四类的口径都不合适 | 实现 `Name/Observe/Pressure` 三方法 |

### 参数往哪调

| 参数 | 默认 | 调大 | 调小 |
|---|---|---|---|
| `WithSensitivity`（C） | 1.0 | 抑制更保守（S=C 才丢一半） | 更激进（小压力即强抑制） |
| `WithProbeRatio` | 0.02 | 深度抑制期反馈更足，穿透流量更多 | 反馈变稀；0=关闭探测（可逼近全丢） |
| `WithLatencyTarget` | 200ms | 对变慢更宽容 | 更早感知劣化 |
| `WithRejectionK` | 2.0 | 容忍更高失败率 | 更早感知失败 |
| `WithBatch`（max/min） | 100/1 | 过载时单批冲击更大、吞吐更高 | 反馈更细、对下游更温和 |
| `WithBaseWait` | 1s | 深度抑制时等待上限更高 | 延迟执行节奏更快 |

调参从默认值起步，通过 `_pressure`、`_suppression`、`_decisions_drop_total`
定位现象，然后只调对应的那一个参数（例如"抑制太晚"先降 C 或降 target，
不要同时调多个）。运行中调参不必重启：C、探测比例、批次、基准等待可用
`Update` 原子生效，见[运行时更新参数](#运行时更新参数)；表中信号参数
（K / target / β / 窗口）仅构造期可设，运行中的等价调节见
[想改信号参数时的替代做法](#想改信号参数时的替代做法)。
各 option 完整签名与约束见[进阶配置](#信号与决策的进阶配置)。

### 为什么我的请求被丢了？

`ErrSuppressed` 表示 governor 根据反馈判断下游已过载，在请求发出之前就把它
丢弃了，业务应在此返回降级响应。深度抑制期间，探测放行（默认 2%）仍会持续
发出真实请求，远端恢复后 α 自动回落，放行率随之恢复，不需要人工干预。

### 信号与多信号合成

从反馈到抑制的完整公式链（推导与特性分析见 [desc.md](docs/desc.md) §3）：

```text
拒绝信号  S_rej = max(0, (N_total − K·N_success) / (N_total + 1))   成功率高于 1/K 时恒 0
延迟信号  S_lat = max(0, (L_ewma − L_target) / L_target)            延迟低于目标时恒 0
并发信号  S_con = max(0, (n − N_target) / N_target)                 n ≤ N_target 时恒 0
指令信号  S_dir = 剩余等待时长 / 换算基准                            随指令到期线性归零
多信号    S     = max(S_1, …, S_n)                                 最差信号优先
抑制因子  α     = clamp(S / (S + C), 0, 1)                          S=C 时 α=0.5，渐近 1 不达 1
```

```go
lat, _ := governor.NewLatencySignal() // 场景 B：EWMA 耗时超目标值产生压力
rej, _ := governor.NewRejectionSignal() // 场景 A：失败率超 1/K（默认容忍 50%）产生压力
g, _ := governor.New(governor.WithSignals(lat, rej)) // 多信号取最差值（最差信号优先）
```

成败语义可自定义（如把业务中性错误排除在统计外）：

```go
g, _ := governor.New(
	governor.WithSignals(rej),
	governor.WithClassifier(func(err error) governor.Outcome {
		if errors.Is(err, context.Canceled) {
			return governor.OutcomeIgnore // 调用方取消：不计入成败统计
		}
		if err == nil {
			return governor.OutcomeSuccess
		}
		return governor.OutcomeFailure
	}),
)
```

### 在途 / 队列深度信号（ConcurrencySignal）

本地过载（在途打满、队列堆积）已内置信号：超出 N_target 线性升压
（n = 2×N_target 时 S=1），与延迟 / 拒绝信号经 `max` 合成，无需自定义。
`Signal` 接口没有"操作开始"事件，故该信号在 `Name/Observe/Pressure` 之外另暴露
`Enter`/`Leave` 显式计数（`Observe` 为空实现，`Record` 反馈不改变计数）：

```go
conc, _ := governor.NewConcurrencySignal(
    governor.WithConcurrencyTarget(200), // 压力 0 的分界线，按下游并发容量设定
)
g, _ := governor.New(governor.WithSignals(lat, rej, conc))

// 队列深度口径：入队处 Enter、出队/完成处 Leave（建议 defer 配对）
conc.Enter()
defer conc.Leave()
```

在途请求数口径：放行后 `Enter`、完成后 `Leave`，本地丢弃不计入（同 desc.md §3.1）。
经[传输层适配器](#传输层适配器)使用时由适配器**自动配对**——信号集合中的
`ConcurrencySignal` 无需业务干预（流式 RPC 的离开点口径见
[gRPC 适配器](#grpcclient-interceptor)）。计数不随时间衰减，
未配对的 `Enter` 会永久抬高压力，务必配对。

### 服务端指令信号（DirectiveSignal）

下游显式下发的等待指令（429 + `Retry-After`、gRPC `RetryInfo`）是最权威的压力
来源——无需等滑窗 / EWMA 慢慢收敛。喂入时 S = 指令时长 / 换算基准（默认 1s，
`WithDirectiveScale` 可调，即"服务端要求等 1s 时 S=1"），随后随指令自身时长
**线性衰减至 0**：到期自行解除，不产生陈旧压力钉住 α。与其他信号经 `max`
合成，无特殊通道；`Observe` 为空实现，`Record` 反馈不改变它。

喂入两条路，调同一方法（`Feed` / `FeedAt`，后者供时钟注入的测试）：

```go
dir, _ := governor.NewDirectiveSignal()
g, _ := governor.New(governor.WithSignals(rej, dir))

dir.Feed(30 * time.Second) // 业务手动喂：X-RateLimit 等无统一格式的头自行换算
```

经[传输层适配器](#传输层适配器)使用时**自动解析**：httpx 解析 `Retry-After` 头
（延迟秒数与 HTTP 日期两种形式，缺失或不可解析不喂）；grpcx 解析状态错误的
`RetryInfo` detail。`Record` 的失败分类与指令喂入并存——失败率给大势，
指令给即时且精确的收敛速度。

## 业务自定义决策（只读暴露）

```go
s := g.Pressure()    // 合成压力指数 S（最差信号优先）
a := g.Suppression() // 抑制因子 α
for _, snap := range g.Signals() {
	log.Printf("signal=%s pressure=%v", snap.Name, snap.Pressure)
}
if s > 2 { /* 业务侧切只读模式等，观测不是控制 */ }
```

挂调试端点用 `Snapshot`：单次加锁采集三个只读出口，反馈路径驱动的状态严格一致
（`Feed`/`Enter` 外部喂入的信号各自为原子读），带 JSON 友好标签可直接序列化：

```go
snap := g.Snapshot()
// {"pressure":2,"suppression":0.667,"signals":[{"name":"latency","pressure":2}]}
json.NewEncoder(w).Encode(snap)
```

## 状态跃迁回调（OnTransition）

跃迁默认以日志输出（低频 INFO/WARN）；接告警 / webhook 用 `WithOnTransition` 类型化回调
（构造期固定，`Update` 拒绝更换），无需解析日志文本。跃迁在锁内判定、**锁外同步
派发**——回调慢只拖慢触发它的那次调用，不阻塞其他请求，但仍须快速返回；
panic 一律 recover。只推跃迁（低频），DEBUG 级 wait/batch 逐次变化不进回调；
并发触发时回调间不保证全局到达顺序，顺序以事件的 From/To 为准。

```go
g, _ := governor.New(
    governor.WithSignals(lat, rej),
    governor.WithOnTransition(func(tr governor.Transition) {
        switch tr.Kind {
        case governor.TransitionSuppressionStarted:
            alert(fmt.Sprintf("抑制开始 α=%.2f driver=%s/%.2f", tr.To, tr.Driver, tr.DriverPressure))
        case governor.TransitionWaitEngaged:
            alert(fmt.Sprintf("延迟执行生效 wait=%.1fs driver=%s", tr.To, tr.Driver))
        }
    }),
)
```

`Transition{Kind, From, To, Driver, DriverPressure}`：Kind 覆盖
suppression_started / deep_suppression / suppression_stopped（From/To 为 α）、
wait_engaged / wait_released（From/To 为等待秒数）；Driver 为压力最大的信号名。
**Kind 判定沿用既有优先级**：α 从 <0.5 直接跳过 0.9 时只发 suppression_started、
不发 deep_suppression——快速爬坡会跳过 deep 事件。跃迁由反馈路径触发（α 三档经
`Record`，wait 两态经 `Wait`），与对应日志同源同频。回调里做告警/webhook 可以，
改变配置不行（观测不是控制）。经[传输层适配器](#传输层适配器)接入时，用适配器的
`WithOnTransition`（首参为 host / target）接收各下游实例的跃迁。

## 感知/决策组件单独复用

```go
sig, _ := governor.NewLatencySignal(governor.WithLatencyTarget(100 * time.Millisecond))
sig.Observe(time.Now(), governor.OutcomeSuccess, took)
s := sig.Pressure(time.Now())

alpha := governor.SuppressionFactor(s, 1.0) // 纯函数：clamp(s/(s+c), 0, 1)
```

实现 `Signal` 接口（`Name/Observe/Pressure`）即可接入自定义信号；在途请求数 /
队列深度已内置（`ConcurrencySignal`，见上文）。
`Pressure` 为只读观测；`RejectionSignal` / `LatencySignal` 在统计饥饿（窗口/阈值内
无新样本）时沿用上一次计算出的压力，从未有样本时返回 0；`ConcurrencySignal`
的计数恒反映当前状态，不随时间衰减。

### 信号与决策的进阶配置

```go
rej, _ := governor.NewRejectionSignal(
	governor.WithRejectionK(3),              // 调节系数 K（默认 2，即容忍约 50% 失败率）
	governor.WithRejectionWindow(time.Minute), // 聚合窗口（默认 90s）
)
lat, _ := governor.NewLatencySignal(
	governor.WithLatencyTarget(100*time.Millisecond),
	governor.WithLatencyBeta(0.3),             // EWMA 平滑系数 β（默认 0.4，建议 0.3~0.5）
	governor.WithLatencyWindow(2*time.Minute), // 采样饥饿阈值（默认 90s）
)
```

其他导出项：

- `Clock` / `WithClock`：可注入时间源（`Now` + 可被 ctx 取消的 `Sleep`），
  供测试模拟收敛过程；默认系统时钟。
- `Decision.Probe()`：报告本次放行是否为探测请求（探测放行仍是真实远端调用，
  其结局照常计入反馈）。
- `Wait` 在 ctx 已取消/超时时不睡眠，直接返回令牌。
- 各 `With*` option 传 `nil`（如 `WithClassifier(nil)`、`WithMeter(nil)`、
  `WithLogger(nil)`）一律构造失败；恢复默认只需不传该 option。

### 运行时更新参数

调节参数（`WithSensitivity` / `WithProbeRatio` / `WithBatch` / `WithBaseWait`）
可在不停机的情况下通过 `Update` 生效，适合配合配置中心、管理端口或 SRE 预案
动态调参；不需要重建 Governor，滑动窗口统计也保留：

```go
// 观测到 "_suppression" 长期高位，把敏感度调保守、批次调小
if err := g.Update(
    governor.WithSensitivity(2.0),
    governor.WithBatch(50, 5),
); err != nil {
    // 任一 option 报错、校验失败或试图变更结构性字段时，
    // 当前配置原样保留，可安全重试
}
```

- **原子生效**：全部 option 应用并校验通过后才整体切换；失败时旧配置仍在用。
- **结构性字段不可变更**：信号集合、分类器、时钟、Meter、Logger、指标前缀、
  跃迁回调、随机源传入 `Update` 会被拒绝（信号类型与口径保持稳定，统计连续可比）。
  信号自身参数（`WithRejectionK` / `WithRejectionWindow` / `WithLatencyTarget` /
  `WithLatencyBeta` / `WithLatencyWindow` / `WithConcurrencyTarget` /
  `WithDirectiveScale`）同为构造期固定，运行时不可调整；
  口径级变更（换 K / target / 窗口 / β）须按新口径重建信号与 Governor（统计清零）。
- 更新成功记一条 INFO 日志（含各参数 from→to），便于审计谁在何时调了什么。

全部参数的归属、默认值、约束与运行时可调性汇总见
[策略与参数手册 · 参数总表](docs/strategies.md#参数总表)。

#### 想改信号参数时的替代做法

运行中想调整信号容忍度时，先用 `Update` 支持的四个参数，通常足以达到同等目的：

| 想达到的效果 | 运行时的处理方式 |
|---|---|
| 改容忍度/灵敏度（K、target 的效果） | `Update(WithSensitivity(...))`：α = S/(S+C)，C 是全部信号共享的灵敏度旋钮，即时增减抑制强度（S=0 时调 C 无效果，属正常——无压力即无抑制） |
| 深度抑制期反馈量 | `Update(WithProbeRatio(...))` |
| 过载时单批冲击 | `Update(WithBatch(...))` |
| 延迟执行节奏 | `Update(WithBaseWait(...))` |
| 更换口径本身（K/窗口/target/β） | 不支持运行时调整，需重建信号与 Governor |

## 多下游管理器（Group）

"一个下游目标一个实例"的原则不变；下游多了以后，用 Group 免去逐实例 `New`、
拼前缀、逐个查快照。按 key 惰性创建并复用，统一生成指标前缀，聚合信号快照。
Group 是构造便利工具，**不是全局单例**：各实例独立持锁（天然分片语义不变），
仍可脱离 Group 单独构造与使用。实例的操作不经过 Group 的锁（`Get` 本身取读锁，
建议启动期获取实例并长期复用，而非每个请求调用一次）。

```go
grp, err := governor.NewGroup()
if err != nil { /* ... */ }

user, err := grp.Get("user-service") // 惰性创建，同 key 复用同一实例
if err != nil { /* ... */ }
v, err := governor.Do(ctx, user, callUser) // 用法与普通 Governor 完全一致

for key, snaps := range grp.Signals() { // 聚合信号快照：map[key][]SignalSnapshot
    for _, s := range snaps {
        log.Printf("%s signal=%s pressure=%v", key, s.Name, s.Pressure)
    }
}
```

- **信号逐实例创建**：信号持有可变统计状态，不可跨实例共享，故经
  `WithSignalFactory` 工厂创建（默认 `RejectionSignal`，K=2、窗口 90s）；
  `WithKeyPrefix` 自定义前缀函数，默认 `governor_<key>`（key 中的 `.`、`:`
  等字符替换为 `_`）。
- **模板 option**：`WithGovernorOptions(...)` 透传核心 option（C、探测比例、
  批次、基准等待、分类器、Meter 等）到每个实例；其中的 `WithSignals` /
  `WithMetricPrefix` 会被 Group 接管的同名配置覆盖。
- **前缀碰撞检测**：不同 key 经前缀规整后若产生相同指标前缀（如 `user.service`
  与 `user_service`），后创建的 key 报错——key 须在规整后唯一，或经
  `WithKeyPrefix` 自定义消除；自定义前缀函数的输出同样参与检测。
- `Get` 对空 key 报错；实例构造失败时报错且不缓存（下次调用重试）；
  `Keys()` 枚举已创建实例，`Signals()` 仅含已创建的实例。

## 传输层适配器

调用点手工包 `Do` 的替代方案：适配器按下游自动创建并复用 Governor，自动完成决策与
反馈（成败 + 耗时），不改 `Do`/`Allow` 契约，`ErrSuppressed` 照常透出给调用方降级。
注册表持有在适配器实例内，非包级全局；Governor 仍可脱离适配器单独构造与使用。

### HTTP（RoundTripper）

`adapter/httpx`（`governorhttp`），无新增第三方依赖，随核心模块分发：

```go
import governorhttp "github.com/jninng/governor/adapter/httpx"

tr, err := governorhttp.New(nil) // nil 时底层用 http.DefaultTransport
if err != nil { /* ... */ }
client := &http.Client{Transport: tr}

resp, err := client.Get(url)
if errors.Is(err, governor.ErrSuppressed) {
    return fallback, nil // 过载被本地丢弃：请求未发出，在此降级
}

// 请求级旁路：health check 等不参与抑制（不判定、不记录）
req = req.WithContext(governorhttp.WithoutSuppression(ctx))
```

按 host 惰性创建 Governor：默认信号 `RejectionSignal`（K=2、窗口 90s）；默认分类为
网络错误与 429/5xx 记失败、调用方取消不计入、其余成功；指标前缀 `governor_<host>`
（host 中的 `.`、`:` 等字符替换为 `_`）。信号工厂、分类器、C、探测比例、前缀与
Meter 均可经 option 调整；`Governor(host)` 可取实例查询只读状态。
信号集合中的 `ConcurrencySignal` / `DirectiveSignal` 自动接线：前者放行后 `Enter`、
`Record` 后 `Leave`，本地丢弃与旁路请求不参与在途计数；后者遇 `Retry-After` 头自动
喂入（延迟秒数与 HTTP 日期两种形式）。

两点口径说明：成败记录止步于 RoundTrip，响应体读取阶段的失败（截断、解码错误）
不进反馈，需要体级成败口径的业务改用 `governor.Do`/两段式；http.Client 的重定向
每一跳独立判定与记录，链路中途被抑制表现为包装了 `ErrSuppressed` 的 `*url.Error`。
不同 host 规整后产生相同指标前缀（如 `a.b:80` 与 `a_b:80`）时，后创建的 host 报错。

### gRPC（client interceptor）

`adapter/grpcx`（`governorgrpc`），独立 module：核心库不引入 grpc-go 依赖，
用到的项目单独引入：

```go
import governorgrpc "github.com/jninng/governor/adapter/grpcx"

ix, err := governorgrpc.New()
if err != nil { /* ... */ }
conn, err := grpc.NewClient(target,
    grpc.WithTransportCredentials(insecure.NewCredentials()),
    grpc.WithChainUnaryInterceptor(ix.Unary()),
    grpc.WithChainStreamInterceptor(ix.Stream()),
)

err = conn.Invoke(ctx, method, req, reply)
if errors.Is(err, governor.ErrSuppressed) {
    return fallback, nil // 在此降级
}
```

按 ClientConn target 惰性创建 Governor（同一 target 的多个连接共享一个实例）。
unary 以一次调用为一操作；stream 以流结束为一操作——`RecvMsg` 返回 `io.EOF` 记成功、
其余错误按分类记录（含 `SendMsg` 因传输写失败返回的 `io.EOF`，grpc 契约允许），
未读完即弃用则不记录（与两段式不 `Record` 同语义）。
默认分类：`ResourceExhausted` / `Unavailable` / `DeadlineExceeded` 记失败
（429/503 与超时的等价码），`Canceled` 及其余错误码不计入（多与业务语义相关而非
过载），可经 `WithClassifier` 整体替换。option 与 HTTP 适配器一致；不同 target
规整后前缀碰撞同样会在创建时报错。
请求级旁路：`WithoutSuppression(ctx)` 标记的调用完全绕过抑制与反馈（不判定、不记录）。
信号集合中的 `ConcurrencySignal` / `DirectiveSignal` 自动接线：前者放行后 `Enter`、
调用返回 / 流结束后 `Leave`，本地丢弃与旁路调用不参与在途计数；stream 以流结束为
离开点，未读完即弃用的流不会离开、计数持续抬升——须保证流被读完或以错误终结。
后者遇状态错误的 `RetryInfo` detail 自动喂入。

## 埋点（OpenTelemetry 指标 + slog 日志）

日志注入标准库 `*slog.Logger`，指标注入 OpenTelemetry 的 `metric.Meter`：

```go
import "log/slog"

g, _ := governor.New(
	governor.WithSignals(lat),
	governor.WithLogger(slog.Default()), // 缺省 discard（默认静默）
	governor.WithMetricPrefix("redis"),  // 多实例区分（指标不设实例级 label）；默认 "governor"
)
```

指标两种接法：

```go
// 显式注入：用你的 provider 造一个 Meter 传入
meter := provider.Meter("myapp") // provider 如 go.opentelemetry.io/otel/sdk/metric 的 *MeterProvider
governor.New(governor.WithSignals(lat), governor.WithMeter(meter))

// 全局联动：不传 WithMeter 时缺省取全局 MeterProvider——
// 未配置即 noop 静默，首次 otel.SetMeterProvider 后已建 Governor 自动接入
otel.SetMeterProvider(provider)
governor.New(governor.WithSignals(lat))
```

全局 provider 只有首次 `SetMeterProvider` 生效：此前创建的实例（含 `Group.Get` /
适配器惰性创建的）随之自动接入，之后再次 Set 被忽略。运行时依赖限于
`go.opentelemetry.io/otel`（缺省联动用）与 `go.opentelemetry.io/otel/metric`
（sdk 仅测试断言时需要）。

指标一览（前缀默认 `governor`）：

- gauge：`_pressure`（合成压力 S）、`_suppression`（抑制因子 α）、`_signal_pressure`
  （每信号压力 S，带 `signal` 属性，取值为 `Signal.Name()`）、`_batch_size`、
  `_wait_seconds`（当前配置等待时长，值不变不更新）
- counter：`_decisions_allow_total` / `_decisions_drop_total` / `_decisions_probe_total`、
  `_probe_success_total` / `_probe_failure_total`（探测放行后的成败）、
  `_operations_ignored_total`（被分类器归为 `OutcomeIgnore` 的放行决策）、
  `_waits_canceled_total`（`Wait` 的 ctx 已取消或等待中被取消）
- histogram：`_operations_seconds`（实际发往远端的操作耗时）、`_waits_seconds`
  （每次 `Wait` 的实际等待时长：ctx 取消截断按实际经过时长计，跳过睡眠记 0）

指标名与耗时单位保持 snake_case 口径（`*_total` / `_seconds`）。
放行决策只计 allow、探测放行只计 probe（互斥不叠加）。被 `OutcomeIgnore` 分类
（如调用方取消）的放行决策计入 `_operations_ignored_total`、不计入
`_operations_seconds`；放行后业务未调用 `Record` 的决策两者都不出现（两段式靠
业务自觉，库内无解）。

## 性能与并发模型

- **并发安全**：每个 `Governor` 一把锁、每个信号一把锁；无后台协程、
  无 ticker（滑窗惰性过期，读写时清理）。
- **天然分片**：一个下游目标一个实例，锁不跨实例；多目标部署时竞争随
  实例数摊薄，无需额外协调。
- **开销定位**：控制路径是纯内存计算，成本远低于其保护的远端调用；
  量级与扩展性请在目标平台实测（[bench_test.go](bench_test.go)），复现命令四组：

  ```bash
  # 1) 吞吐与分配基线
  go test -run '^$' -bench . -benchmem

  # 2) 并行度扩展性（ns/op 随 P 上升而退化 = 锁竞争代价）
  go test -run '^$' -bench 'Do|Allow|Record' -benchmem -cpu 1,4,28

  # 3) 锁竞争画像（等待时间按调用点聚合）
  go test -run '^$' -bench 'Parallel' -benchtime 2s -mutexprofile mutex.out
  go tool pprof -top -nodecount 15 mutex.out

  # 4) CPU 热点
  go test -run '^$' -bench 'DoLatency' -benchtime 2s -cpuprofile cpu.out
  go tool pprof -top -nodecount 20 cpu.out
  ```

## 能力边界（ADR-0002）

控制动作仅丢弃、缩批、延迟三种；另有只读输出（`Pressure` / `Suppression` /
`Signals` / `Snapshot`），供观测，不参与控制。它不是熔断器（无状态机）、不内置降级
（被抑制时以 `ErrSuppressed` 快速失败，降级响应由业务构造）、不是并发信号量
（不限 in-flight）、不是重试引擎（`Wait` 只延后请求、不丢弃，不是失败后的退避）。
完整否定清单见 [ADR-0002](docs/adr/0002-flow-control-only-no-breaker.md)。

## 文档

- [CONTEXT.md](CONTEXT.md) — 领域术语表
- [docs/strategies.md](docs/strategies.md) — 策略与参数手册（各策略公式、参数约束、指标与日志）
- [docs/desc.md](docs/desc.md) — 算法理论设计
- [docs/adr/](docs/adr/) — 架构决策记录

## 许可证

[MIT](LICENSE) © JNinng

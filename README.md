# GO-NETCORE 默认 HTTP 服务器

[![Go Reference](https://pkg.go.dev/badge/github.com/go-netcore/banality.svg)](https://pkg.go.dev/github.com/go-netcore/banality)
[![Go 1.21+](https://img.shields.io/badge/Go-1.21%2B-00ADD8?logo=go&style=flat-square)](https://go.dev/dl/)
[![Apache-2.0 License](https://img.shields.io/badge/license-Apache--2.0-blue.svg?style=flat-square)](LICENSE)
[![Latest Tag](https://img.shields.io/github/v/tag/go-netcore/banality.svg?style=flat-square)](https://github.com/go-netcore/banality/tags)

<div align="left">

中文 | [English](README_EN.md)

</div>

`banality` 是 GO-NETCORE 的默认 HTTP 服务器，实现
`github.com/go-netcore/abs/server.IServer`。它直接基于标准库 `net` 管理监听器、
TLS 连接、HTTP/1.0 与 HTTP/1.1 报文、keep-alive、请求体和响应写入，并通过 Feature
集合向 HTTP 处理管线提供请求、响应、连接、生命周期和协议升级能力。

本模块负责网络宿主和 HTTP/1.x 协议边界，不实现路由、会话、认证、静态文件、
WebSocket 业务或 HTTP/2 帧运行时。HTTP/2 的 ALPN/h2c 连接在这里识别并移交给上层协议模块。

## 使用要求

- Go 1.21 或更高版本。
- `github.com/go-netcore/abs v1.0.2` 或兼容版本。
- `github.com/go-netcore/core v1.0.2` 或兼容版本。
- `github.com/go-netcore/ginject v1.0.1` 或兼容版本。

## 安装

```bash
go get github.com/go-netcore/banality@latest
```

## 快速开始

`AddDefaultServer` 把默认服务器及其 Feature 构建器注册到依赖注入容器。下面的程序
完成注册、构建容器并解析 `server.IServer`；实际请求管线由 `ghost` 或自定义宿主提供：

```go
package main

import (
	"fmt"

	"github.com/go-netcore/abs/server"
	"github.com/go-netcore/banality"
	"github.com/go-netcore/core"
	"github.com/go-netcore/core/logging"
	"github.com/go-netcore/ginject"
)

func main() {
	services := core.New[*ginject.ServiceCollection]()
	services.AddTransient(core.TypeOf[logging.ILogger](), core.TypeOf[*logging.Logger]())
	banality.AddDefaultServer(services)

	provider := services.BuildServiceProvider(nil)
	instance := ginject.GetRequiredService[server.IServer](provider)
	fmt.Printf("server ready: %T\n", instance)
}
```

运行结果：

```text
server ready: *banality.Server
```

`AddDefaultServer` 只注册组件，不启动监听器。宿主获得 `IHttpApplication` 后调用
`StartAsync`，并在退出时等待 `StartAsync` 返回的任务和 `StopAsync` 完成。使用
`ghost` 时这些步骤由 Web 主机构建器自动完成，可通过 `ConfigureBanality` 配置选项：

```go
builder.ConfigureBanality(func(_ ghost.IWebHostBuilderContext, options *server.Options) {
	options.MaxRequestBodySize().Set(64 << 20)
	options.KeepAliveTimeout().Set(90 * time.Second)
})
```

## 服务器配置

选项通过 `*server.Options` 的属性设置。未赋值时使用以下默认值：

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `MaxRequestBufferSize` | 1 MiB | 单个请求头缓冲区上限 |
| `MaxResponseBufferSize` | 1 MiB | 启动响应前的内存缓冲上限 |
| `MaxRequestBodySize` | 28 MiB | 单个请求体上限；超限返回 413 |
| `MaxRequestHeaderCount` | 100 | 请求头条目上限 |
| `RequestHeadersTimeout` | 30 秒 | 读取完整请求头的期限 |
| `KeepAliveTimeout` | 120 秒 | 空闲 keep-alive 连接存活期限 |
| `RequestBodyTimeout` | 30 秒 | 从请求头完成开始计算的请求体读取期限 |
| `ResponseWriteTimeout` | 30 秒 | 单次响应写期限；每次实际写入都会刷新 |
| `MaxConcurrentConnection` | `1 << 32` | 连接处理上限；正数最小值为 8 |
| `EnableLog` | `true` | 是否输出服务器生命周期日志 |
| `AutoChunk` | `false` | 超过响应缓冲后是否自动改用 chunked 编码 |

选项写入非法值会立即 panic，避免错误配置直到接收请求时才暴露。服务器在
`StartAsync` 时读取配置，运行期间修改不会重新加载监听器。

## 协议与 TLS

- 监听地址以 `http://` 或 `https://` 开头；其他前缀会作为启动错误处理。
- `https://` 要求 Feature 集合中存在 `server.IServerCertificateFeature`，由其提供 TLS 证书。
- TLS 协商 `h2`，或明文连接在请求行之前出现 HTTP/2 client preface 时，服务器创建
  `IHttp2ConnectionFeature` 并 detach 原始连接，由 `http2` 模块继续协议处理。
- HTTP Upgrade 通过 `IHttpUpgradeFeature.UpgradeAsync` 移交升级后的双向流。
  WebSocket、h2c Upgrade 等具体协议由对应模块完成。
- HTTP/1.0 与 HTTP/1.1 支持 keep-alive、`Content-Length`、chunked 请求体、trailer、
  `Expect: 100-continue`、HEAD、204/304 framing 和连接复用。

## 生命周期与并发

`StartAsync` 对同一实例是幂等操作，返回监听任务；没有应用、没有地址或启动失败时任务会
快速结束，监听失败通过任务错误返回。`StopAsync` 可重复调用，也可在启动前调用；它取消
服务器 token、关闭监听器和活动连接、取消在途请求，并最多等待 3 秒完成 worker 收口。

服务器实例不支持停止后重新启动。调用方必须等待 `StartAsync` 和 `StopAsync` 任务，
否则可能丢失监听失败、TLS 配置错误或关闭超时。每个 HTTP/1.x 连接按请求顺序处理；
并发上限由 `MaxConcurrentConnection` 控制。请求级对象从对象池复用，不能在请求结束后继续持有。

## 当前限制

- 不提供 HTTP/2 帧解析、路由、会话、认证、WebSocket 业务或静态文件服务。
- 不提供反向代理、HTTP/3、自动证书轮换或结构化指标导出。
- `StopAsync` 使用固定 3 秒 worker 屏障；未退出的业务任务不会无限阻塞进程关闭。
- 协议升级后的连接所有权移交给上层模块，服务器不再对其执行 HTTP/1.x 解析。

## 文档

- [API 参考](https://pkg.go.dev/github.com/go-netcore/banality)
- [指南](https://doc.go-netcore.net/cn/banality)
- [源码仓库](https://github.com/go-netcore/banality)

## 许可证

本项目使用 [Apache License 2.0](LICENSE)。

# HTTP服务器-banality

[![GoDoc](https://godoc.org/github.com/go-netcore?status.svg)](https://godoc.org/github.com/go-netcore/banality)

<div align="left">

中文 | [English](README_EN.md)

</div>

此包是HTTP服务器的扩展实现，是基于[Go](http://golang.org/)原生`net`包的全新实现，完全适配IoC模式。使用了大量的对象池来管理解析HTTP消息时使用的对象，并使用了本地伪线程池（[ThreadQueueLocal](https://pkg.go.dev/github.com/go-netcore/core@1.0.0/threadingp#ThreadQueueLocal)）对协程进行复用，降低系统开销。默认提供HTTP协议升级特性（[IHttpUpgradeFeature](https://pkg.go.dev/github.com/go-netcore/abs@1.0.0/http/features#IHttpUpgradeFeature)），但不提供具体的升级服务，应以扩展的方式实现。

### 文档
* [API 参考](https://pkg.go.dev/github.com/go-netcore/banality#pkg-overview)
* [指南](http://doc.go-netcore.net/cn/banality)

### Server对象
HTTP服务器对象，是抽象包的`abs/server.IServer`接口的实现。
### 依赖注入
可通过调用[AddDefaultServer](https://pkg.go.dev/github.com/go-netcore/banality#AddDefaultServer)注册必要的组件。
> *此包是GO-NETCORE构架默认使用的HTTP服务器，由框架自动调用。*

# nacos-greeter-demo

一个用 [moon-nacos-client](https://github.com/NotYourD3/moon-nacos-client) 写的
微服务示例 —— 由 AI 从零编写，作为"外部用户拿着这个 SDK 能不能写出真实服务"的
验收。它不引用 SDK 的任何内部包，所有依赖都来自 mooncakes.io 注册表
（见 `moon.mod` 的 `import`）。

## 它是什么

一个 greeter 服务，拆成两个角色：

| 程序 | 角色 | 演示的能力 |
| --- | --- | --- |
| `cmd/server` | 服务提供方 | 配置中心热重载、服务注册、HTTP 服务 |
| `cmd/client` | 服务消费方 | 服务发现、加权实例选择、真实 HTTP 调用、实例变更推送 |

## 运行

需要本地 Nacos（默认 `127.0.0.1:8848`，2.x 均可）：

```bash
startup.cmd -m standalone        # Nacos 发行包里
```

三个终端：

```bash
moon run cmd/server              # 终端 1：greeter 服务起来了
moon run cmd/client              # 终端 2：通过 Nacos 发现并调用它
curl "http://127.0.0.1:8081/greet?name=MoonBit"   # 终端 3：不走 SDK，直接请求
```

server 启动时会自动发布配置 `greeter-config.json`（内容
`{ "greeting": "Hello" }`），并把自己注册成 `greeter` 服务的实例。

## 值得试的三件事

**改配置，不重启。** 用另一个进程通过 SDK 改配置：

```bash
moon run cmd/publish -- 你好
curl "http://127.0.0.1:8081/greet?name=MoonBit"   # 你好, MoonBit!
```

也可以在 Nacos 控制台改 `greeter-config.json` 的 `greeting`。server 进程没有
重启，靠的是 SDK 的配置订阅推送。（dataId 不能带 `/`，所以用的是
`greeter-config.json`。）

**改权重，调用跟着变。** 在控制台把 server 实例的 `weight` 改成 `0`，
client 的 `select_one` 立刻选不到它（`weight > 0` 是路由的硬条件）；
改回去，又恢复。注册第二个实例（换一个端口再起一个 server 不行——
Nacos 2.x 一条连接一个服务只能注册一个实例，另起一个进程），client
会在两个实例间按权重分配。

**杀掉 Nacos，再拉起来。** 两个进程都不需要动：SDK 自动重连重建连接，并在
重连完成的那一刻主动重放注册与订阅（0.1.3 起，不需要应用代码定时调用
`replay_all()`）。server 进程的代码里注册之后就不再碰命名 API，实例照样会
回到服务端，client 只会短暂看到"没有可选实例"。

## 结构

```
cmd/server/main.mbt   # 服务提供方：配置订阅 + 实例注册 + HTTP 服务
cmd/client/main.mbt   # 服务消费方：订阅 + select_one + HTTP 调用
```

## License

Apache-2.0

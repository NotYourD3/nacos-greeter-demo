// greeter 服务 —— 一个真实使用 moon-nacos-client 的微服务。
//
// 这个程序刻意写得像一个"第三方用户"会写的东西：它不碰 SDK 的内部包，
// 只用从 mooncakes.io 注册表拉下来的公开 API（见 moon.mod 的 import）。
//
// 启动后它做三件事：
//
//   1. **配置热重载**：greeting 模板存在 Nacos 配置中心（`greeter-config.json`），
//      首次启动时发布默认值。之后在 Nacos 控制台改这条配置，服务**不重启**，
//      下一个请求就用新模板 —— 靠的是 `config.subscribe` + `next_change` 的推送。
//   2. **服务注册**：把自己注册成 `greeter` 服务的实例，别的进程（本 demo 的
//      `cmd/client`）通过 Nacos 发现它。
//   3. **HTTP 服务**：`GET /greet?name=MoonBit` 返回模板渲染的问候语。
//
// 长连接的韧性是 SDK 内建的：杀掉 Nacos 再拉起来，注册和订阅会自动恢复，
// 这个进程不用管。可以试：`moon run cmd/server` 跑着，重启 Nacos，再跑 client。
//
// 运行（需要本地 Nacos，默认 127.0.0.1:8848）：
//
//   moon run cmd/server
//
// 然后另开一个终端：  moon run cmd/client
// 或者直接 curl：      curl "http://127.0.0.1:8081/greet?name=MoonBit"

///|
fn log(line : String) -> Unit {
  eprintln("[greeter] " + line)
}

///|
/// 从配置 JSON 里取 greeting 前缀。解析不出来就用默认值——坏配置不应该打死服务。
fn parse_template(content : String) -> String {
  let json = @json.parse(content) catch { _ => return "Hello" }
  match json {
    Object(map) =>
      match map.get("greeting") {
        Some(String(s)) => s
        _ => "Hello"
      }
    _ => "Hello"
  }
}

///|
/// 服务当前生效的 greeting 前缀。配置推送任务写它，HTTP 请求任务读它，
/// 两个任务并发，所以用一把互斥锁保护。
struct Greeter {
  mutex : @async.Mutex
  mut template : String
}

///|
fn Greeter::new(template : String) -> Greeter {
  { mutex: @async.Mutex(), template, }
}

///|
async fn Greeter::update(self : Greeter, template : String) -> Unit {
  self.mutex.acquire()
  self.template = template
  self.mutex.release()
}

///|
async fn Greeter::render(self : Greeter, name : String) -> String {
  self.mutex.acquire()
  let template = self.template
  self.mutex.release()
  "\{template}, \{name}!"
}

///|
/// 配置监听循环：每次推送都重新读一遍配置（推送不带内容），更新模板。
///
/// 推送超时返回 None 是常态，接着等就行；读失败也不退出——下一次推送
/// 会再给一次机会。这个任务常驻，进程活着它就活着。
async fn watch_config(
  config : @moon-nacos-client.ConfigClient,
  key : @moon-nacos-client.ConfigKey,
  greeter : Greeter,
) -> Unit {
  while true {
    let changed = config.next_change(60000) catch { _ => None }
    match changed {
      Some(_) => {
        let current = config.get_config(key) catch { _ => None }
        match current {
          Some(value) => {
            greeter.update(parse_template(value.content))
            log("config reloaded: " + value.content)
          }
          None =>
            log("config removed from server; keeping the last known template")
        }
      }
      None => ()
    }
  }
}

///|
/// 从 `/greet?name=MoonBit` 这样的路径里取 query 参数。
fn query_param(path : String, key : String) -> String? {
  match path.rev_find("?") {
    Some(q) => {
      let query : StringView = path[q + 1:]
      for pair in query.split("&") {
        let parts = pair.split("=").collect()
        if parts.length() == 2 && parts[0].to_owned() == key {
          return Some(parts[1].to_owned())
        }
      }
      None
    }
    None => None
  }
}

///|
async fn main {
  @async.with_task_group(group => {
    let client = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr="127.0.0.1:8848",
    ) catch {
      err => abort("connect failed: " + err.to_string())
    }
    let config = client.config()
    let key = @moon-nacos-client.ConfigKey::new("greeter-config.json")

    // --- 1. 配置：读现有的；没有就发布一个默认的 ---
    let mut template = "Hello"
    let existing = config.get_config(key) catch { _ => None }
    match existing {
      Some(value) => {
        template = parse_template(value.content)
        log("loaded config: " + value.content)
      }
      None => {
        let initial = "{ \"greeting\": \"Hello\" }"
        let ok = config.publish_config(key, initial) catch { _ => false }
        log("published default config -> " + ok.to_string())
        // Nacos 的写是异步落盘，写完立刻读可能还读不到——等到读回为止。
        let deadline = @async.now() + 3000
        while @async.now() < deadline {
          let check = config.get_config(key) catch { _ => None }
          match check {
            Some(value) => {
              template = parse_template(value.content)
              log("config is readable now: " + value.content)
              break
            }
            None => @async.sleep(100)
          }
        }
      }
    }
    let greeter = Greeter::new(template)

    // --- 2. 订阅 + 常驻监听任务（改配置不重启生效） ---
    let stale = config.subscribe(key) catch { _ => [] }
    for k in stale {
      log("watching " + k.to_string())
    }
    let _watcher = group.spawn(() => watch_config(config, key, greeter))

    // --- 3. 注册为 greeter 服务的实例 ---
    let service = @moon-nacos-client.ServiceKey::new("greeter")
    let instance = @moon-nacos-client.Instance::new("127.0.0.1", 8081)
    let registered = client.naming().register_instance(service, instance) catch {
        err => {
          log("register failed: " + err.to_string())
          false
        }
      }
    log("registered " + instance.to_string() + " -> " + registered.to_string())

    // SDK 在「下一次命名操作前」重放注册/订阅（避免后台线程自作主张改服务端
    // 状态）。这个服务注册完就不再调用命名 API，所以定时触发一次 replay：
    // Nacos 重启后连接重建，下次 tick 就把实例重新注册回去。
    let naming = client.naming()
    let _replay = group.spawn(() => {
      while true {
        @async.sleep(3000)
        ignore(naming.replay_all() catch { _ => () })
      }
    })

    // --- 4. HTTP 服务 ---
    let addr = @socket.Addr::parse("127.0.0.1:8081")
    let _server_task = group.spawn(() => {
      @http.Server::Server(addr).run_forever((request, _body, conn) => {
        if request.path.has_prefix("/greet") {
          let name = match query_param(request.path, "name") {
            Some(n) => n
            None => "MoonBit"
          }
          let text = greeter.render(name)
          conn.send_response(200, "OK", extra_headers={
            "Content-Type": "text/plain; charset=utf-8",
          })
          conn <+ "\{text}"
        } else {
          conn.send_response(404, "Not Found")
          conn <+ "try /greet?name=MoonBit"
        }
      })
    })
    log("serving on http://127.0.0.1:8081/greet?name=MoonBit")
    log("change greeter-config.json in the Nacos console — no restart needed")
  })
}

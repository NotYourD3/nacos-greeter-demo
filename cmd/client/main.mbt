// greeter 客户端 —— 服务发现的"调用方"侧。
//
// 它不写死任何地址：通过 Nacos 订阅 `greeter` 服务拿到实例列表，然后每轮用
// `select_one`（按权重、只选 healthy + enabled + weight>0 的实例）挑一个，
// 直接对选中的 `ip:port` 发 HTTP 请求。实例上下线、权重调整，下一次调用
// 就会跟着变——调用方代码不需要重新部署。
//
// 运行（先启动 cmd/server）：
//
//   moon run cmd/client
//
// 试着在 Nacos 控制台把 server 实例的 weight 改成 0，客户端立刻选不到它；
// 改回去，又恢复。

///|
fn log(line : String) -> Unit {
  eprintln("[greeter-client] " + line)
}

///|
fn render(instances : Array[@moon-nacos-client.Instance]) -> String {
  let mut out = instances.length().to_string() + " instance(s):"
  for instance in instances {
    out += " " + instance.to_string()
  }
  out
}

///|
/// 对一个实例发一次真实的 HTTP 调用，返回 (状态码, 响应正文)。
/// 失败时返回 None —— 换个实例重试由调用方决定，这里不重试。
async fn call_greeter(
  instance : @moon-nacos-client.Instance,
) -> (Int32, String)? {
  let http = @http.Client::Client(
    "http://" + instance.ip + ":" + instance.port.to_string(),
  )
  let response = http.get("/greet?name=MoonBit")
  let body = http.read_all().text()
  Some((response.code, body))
}

///|

///|
/// 后台监听：实例上下线时打印推送。
async fn watch_instances(naming : @moon-nacos-client.NamingClient) -> Unit {
  while true {
    let change = naming.next_instance_change(60000) catch { _ => None }
    match change {
      Some(c) =>
        log(
          "push: " +
          c.key.to_string() +
          " -> " +
          render(c.instances) +
          (if c.empty_push_ignored { " [empty push ignored]" } else { "" }),
        )
      None => ()
    }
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
    let naming = client.naming()
    let service = @moon-nacos-client.ServiceKey::new("greeter")

    // 订阅拿初始实例列表——返回值就是当前状态，必须读一遍。
    let initial = naming.subscribe(service) catch { _ => [] }
    log("service " + service.to_string() + " -> " + render(initial))

    let _watcher = group.spawn(() => watch_instances(naming))

    // 主循环：每 2 秒发现一次、挑一个、调一次，共 20 秒。
    log("calling /greet through discovered instances for 20s")
    let deadline = @async.now() + 20000
    while @async.now() < deadline {
      let picked = naming.select_one(service) catch { _ => None }
      match picked {
        Some(instance) => {
          let result = call_greeter(instance) catch {
            err => {
              log(
                "call to " +
                instance.to_string() +
                " failed: " +
                err.to_string(),
              )
              None
            }
          }
          match result {
            Some((code, body)) =>
              log(
                "via " +
                instance.to_string() +
                " -> [" +
                code.to_string() +
                "] " +
                body,
              )
            None => ()
          }
        }
        None => log("no selectable instance right now (weight 0? all down?)")
      }
      @async.sleep(2000)
    }
    client.close()
    log("done")
  })
}

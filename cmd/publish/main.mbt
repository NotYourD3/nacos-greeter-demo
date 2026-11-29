// 用 SDK 发布 greeter 配置 —— 验证「改配置不重启」的最简单办法：
//
//   moon run cmd/publish -- 你好
//   curl "http://127.0.0.1:8081/greet?name=MoonBit"
//
// 参数即 greeting 前缀，不传则恢复默认值 Hello。

///|
fn log(line : String) -> Unit {
  eprintln("[greeter-publish] " + line)
}

///|
async fn main {
  let mut greeting = "Hello"
  let args = @env.args()
  if args.length() > 1 {
    greeting = args[1]
  }
  @async.with_task_group(group => {
    let client = @moon-nacos-client.NacosClient::connect(
      group,
      server_addr="127.0.0.1:8848",
    ) catch {
      err => abort("connect failed: " + err.to_string())
    }
    let key = @moon-nacos-client.ConfigKey::new("greeter-config.json")
    let content = "{\"greeting\":\"" + greeting + "\"}"
    let ok = client.config().publish_config(key, content) catch {
        err => abort("publish failed: " + err.to_string())
      }
    log("published greeting=\"" + greeting + "\" -> " + ok.to_string())
    group.return_immediately(())
  })
}

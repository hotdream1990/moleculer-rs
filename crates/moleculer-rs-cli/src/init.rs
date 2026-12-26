//! `mol init`: writes a new Cargo project with a sample service.

use std::{fs, path::Path};

const MAIN_RS: &str = r#"use moleculer_rs::prelude::*;

struct Greeter;

#[service(name = "__NAME__")]
impl Greeter {
    /// `mol call __NAME__.hello '{"name":"Rust"}'`
    #[action]
    async fn hello(&self, ctx: Context) -> Result<String> {
        let name = ctx.params["name"].as_str().unwrap_or("world");
        Ok(format!("Hello, {name}!"))
    }

    /// `mol emit __NAME__.greeted '{"name":"Rust"}'`
    #[event("__NAME__.greeted")]
    async fn greeted(&self, ctx: Context) -> Result<()> {
        println!("greeted: {}", ctx.params);
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let broker = ServiceBroker::builder()
        .transporter(moleculer_rs::nats::Nats::new("nats://127.0.0.1:4222"))
        .service(Greeter)
        .build();
    broker.run().await
}
"#;

const README: &str = "# __NAME__

A Moleculer service written with moleculer-rs.

```sh
cargo run                                  # needs NATS on 127.0.0.1:4222
mol call __NAME__.hello '{\"name\":\"Rust\"}'  # from another terminal
mol emit __NAME__.greeted '{\"name\":\"Rust\"}'
```
";

fn cargo_toml(name: &str) -> String {
    let version = moleculer_rs::VERSION;
    format!(
        "[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n\
         [dependencies]\nmoleculer-rs = {{ version = \"{version}\", features = [\"macros\", \"nats\"] }}\n\
         tokio = {{ version = \"1\", features = [\"macros\", \"rt-multi-thread\"] }}\n"
    )
}

/// Keeps ASCII letters, digits and dashes, so the name works as a package and a service.
fn clean(name: &str) -> String {
    let name: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    name.trim_matches('-').to_owned()
}

/// Creates the project in `dir`; refuses a directory that already has files.
pub fn run(dir: &Path, name: Option<&str>) -> Result<(), String> {
    let non_empty = fs::read_dir(dir).is_ok_and(|mut d| d.next().is_some());
    if non_empty {
        return Err(format!("{} is not empty", dir.display()));
    }
    let default = dir.canonicalize().ok().or_else(|| Some(dir.to_path_buf()));
    let default = default.and_then(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()));
    let name = clean(name.or(default.as_deref()).unwrap_or(""));
    if name.is_empty() {
        return Err("pass --name: no usable name in the directory".into());
    }
    // Cargo refuses these as the name of a package or of its binary.
    let reserved = ["build", "deps", "examples", "incremental"];
    if name.starts_with(|c: char| c.is_ascii_digit()) || reserved.contains(&name.as_str()) {
        return Err(format!(
            "Cargo refuses the name `{name}`: pass another --name"
        ));
    }
    let write = |path: &Path, text: String| {
        fs::write(path, text.replace("__NAME__", &name))
            .map_err(|e| format!("{}: {e}", path.display()))
    };
    fs::create_dir_all(dir.join("src")).map_err(|e| e.to_string())?;
    write(&dir.join("Cargo.toml"), cargo_toml(&name))?;
    write(&dir.join("src/main.rs"), MAIN_RS.into())?;
    write(&dir.join("README.md"), README.into())?;
    println!("Created {} in {}", name, dir.display());
    println!("Next: cd {} && cargo run", dir.display());
    Ok(())
}

//! `mol init`: writes a new Cargo project with a sample service.

use std::{fs, path::Path};

/// The files of a new project, apart from its `Cargo.toml`. `main.rs` is an example of this crate
/// too, so that it is compiled and linted.
const FILES: &[(&str, &str)] = &[
    ("src/main.rs", include_str!("../template/main.rs")),
    ("README.md", include_str!("../template/README.md")),
    (
        "public/index.html",
        include_str!("../template/public/index.html"),
    ),
    (
        "public/main.css",
        include_str!("../template/public/main.css"),
    ),
    ("public/main.js", include_str!("../template/public/main.js")),
    (
        "public/logo.svg",
        include_str!("../template/public/logo.svg"),
    ),
    (".gitignore", "/target\n"),
];

fn cargo_toml(name: &str) -> String {
    let version = moleculer_rs::VERSION;
    format!(
        "[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2024\"\n\n\
         [dependencies]\nmoleculer-rs = {{ version = \"{version}\", features = [\"logging\", \"web\"] }}\n\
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
    let write = |path: &Path, text: &str| {
        fs::write(path, text.replace("__NAME__", &name))
            .map_err(|e| format!("{}: {e}", path.display()))
    };
    for sub in ["src", "public"] {
        fs::create_dir_all(dir.join(sub)).map_err(|e| e.to_string())?;
    }
    write(&dir.join("Cargo.toml"), &cargo_toml(&name))?;
    for (path, text) in FILES {
        write(&dir.join(path), text)?;
    }
    println!("Created {} in {}", name, dir.display());
    println!(
        "Next: cd {} && cargo run, then open http://localhost:3000",
        dir.display()
    );
    Ok(())
}

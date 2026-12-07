//! The Rust port of `apps/server/src/project/repositoryIdentityEntry.ts`: the resolver
//! (`remote-url::resolver`) over the entry's scripted world of process answers and folder facts.

#![forbid(unsafe_code)]

use std::cell::RefCell;

use remote_url::resolver::{Output, World, resolve};
use serde_json::{Value, json};

/// JS truthiness of a JSON value.
fn truthy(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => false,
        Some(Value::Bool(b)) => *b,
        Some(Value::Number(n)) => n.as_f64().is_some_and(|x| x != 0.0),
        Some(Value::String(s)) => !s.is_empty(),
        Some(_) => true,
    }
}

/// `w[key]` for a world that is not null: only objects carry the entry's keys.
fn field<'a>(world: &'a Value, key: &str) -> Option<&'a Value> {
    world.as_object()?.get(key).filter(|value| !value.is_null())
}

struct Fake<'a> {
    world: &'a Value,
    calls: RefCell<Vec<Vec<String>>>,
    error: RefCell<Option<String>>,
}

impl Fake<'_> {
    /// `(w[key] ?? []).includes(name)`.
    fn listed(&self, key: &str, name: &str) -> bool {
        // An array world's `entries` is `Array.prototype.entries`, a function.
        let list = if self.world.is_array() && key == "entries" {
            Some(&Value::Bool(true))
        } else {
            field(self.world, key)
        };
        match list {
            None => false,
            Some(Value::Array(items)) => items.iter().any(|item| item.as_str() == Some(name)),
            Some(Value::String(text)) => text.contains(name),
            Some(_) => {
                self.error.borrow_mut().get_or_insert_with(|| {
                    format!("TypeError: (w.{key} ?? []).includes is not a function")
                });
                false
            }
        }
    }
}

impl World for Fake<'_> {
    fn is_folder(&self, _cwd: &str) -> bool {
        !matches!(
            field(self.world, "folder").and_then(Value::as_str),
            Some("file" | "missing")
        )
    }

    fn has_entry(&self, _cwd: &str, entry: &str) -> bool {
        self.listed("entries", entry) || self.listed("links", entry)
    }

    fn run(&self, command: &str, args: &[String]) -> Option<Output> {
        let mut call = vec![command.to_string()];
        call.extend_from_slice(args);
        let key = serde_json::to_string(&call).unwrap_or_default();
        self.calls.borrow_mut().push(call);
        let fallback = json!({"code": 128});
        let answer = field(self.world, "processes")
            .and_then(|processes| processes.as_object())
            .and_then(|processes| processes.get(&key))
            .filter(|answer| !answer.is_null())
            .unwrap_or(&fallback);
        let get = |name: &str| answer.as_object().and_then(|answer| answer.get(name));
        if truthy(get("fail")) {
            return None;
        }
        let code = match get("code") {
            None | Some(Value::Null) => 0,
            Some(Value::Number(n)) if n.as_f64() == Some(0.0) => 0,
            Some(_) => 1,
        };
        Some(Output {
            code: Some(code),
            stdout: get("stdout")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            timed_out: truthy(get("timedOut")),
        })
    }
}

/// Port of `resolveRepositoryIdentity` (`apps/server/src/project/repositoryIdentityEntry.ts:28`).
pub async fn resolve_repository_identity(
    cwd: String,
    world: serde_json::Value,
) -> Result<String, String> {
    if world.is_null() {
        return Err("TypeError: Cannot read properties of null (reading 'folder')".into());
    }
    let fake = Fake {
        world: &world,
        calls: RefCell::new(Vec::new()),
        error: RefCell::new(None),
    };
    let identity = resolve(&fake, &cwd)?;
    if let Some(error) = fake.error.into_inner() {
        return Err(error);
    }
    Ok(json!({"identity": identity, "calls": fake.calls.into_inner()}).to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn world(remote: &str) -> Value {
        let k = |args: &[&str]| serde_json::to_string(args).unwrap();
        json!({"processes": {
            k(&["git", "-C", "/r", "rev-parse", "--show-toplevel"]): {"stdout": "/r\n"},
            k(&["git", "-C", "/r", "remote", "-v"]): {"stdout": format!("origin\t{remote} (fetch)\norigin\t{remote} (push)\n")},
        }})
    }

    #[test]
    fn resolves_a_github_checkout() {
        let out = futures_lite_block_on(resolve_repository_identity(
            "/r".into(),
            world("git@github.com:T3Tools/t3code.git"),
        ));
        let out: Value = serde_json::from_str(&out.unwrap()).unwrap();
        assert_eq!(out["identity"]["canonicalKey"], "github.com/t3tools/t3code");
        assert_eq!(out["identity"]["displayName"], "T3Tools/t3code");
        assert_eq!(out["calls"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn skips_local_remotes() {
        let out = futures_lite_block_on(resolve_repository_identity(
            "/r".into(),
            world("/srv/repo.git"),
        ));
        assert!(out.unwrap().starts_with("{\"identity\":null"));
    }

    /// The port never awaits, so one poll finishes it.
    fn futures_lite_block_on<F: std::future::Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let waker = std::task::Waker::noop();
        match future
            .as_mut()
            .poll(&mut std::task::Context::from_waker(waker))
        {
            std::task::Poll::Ready(value) => value,
            std::task::Poll::Pending => unreachable!("the port never awaits"),
        }
    }
}

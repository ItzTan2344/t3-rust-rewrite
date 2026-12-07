//! The Rust port of `packages/shared/src/AgentScope.ts` (its pure helpers; the Effect context
//! references are translated with their callers, ADR-006).

#![forbid(unsafe_code)]

use codec_rs::js::{
    as_js_string as as_string, is_js_space, is_undefined, js_string, undefined, utf16_string,
};

use serde_json::{Map, Value};

const AGENT_OOM_SCORE_ADJ: u32 = 300;
const DEFAULT_SHELL: &str = "/bin/sh";

fn raise_oom_score_line() -> String {
    format!("{{ echo {AGENT_OOM_SCORE_ADJ} >/proc/self/oom_score_adj; }} 2>/dev/null")
}

fn launch_script() -> String {
    [raise_oom_score_line().as_str(), "exec \"$@\""].join("\n")
}

// systemd-run needs XDG_RUNTIME_DIR to reach this user's manager.
fn scoped_launch_script() -> String {
    [
        raise_oom_score_line().as_str(),
        ": \"${XDG_RUNTIME_DIR:=$1}\"",
        "export XDG_RUNTIME_DIR",
        "shift",
        "exec \"$@\"",
    ]
    .join("\n")
}

/// `value.prop` for any JS value the bridge delivers: only plain objects carry named properties here.
fn prop(value: &Value, key: &str) -> Value {
    match value {
        Value::Object(o) if !is_undefined(value) => o.get(key).cloned().unwrap_or_else(undefined),
        _ => undefined(),
    }
}

/// `[...value]`: arrays spread their items, strings their code points; anything else throws.
fn spread(value: &Value, what: &str) -> Result<Vec<Value>, String> {
    match value {
        Value::Array(items) => Ok(items.clone()),
        Value::String(s) => Ok(s.chars().map(|c| Value::String(c.into())).collect()),
        Value::Object(_) => match utf16_string(value) {
            Some(s) => Ok(s.chars().map(|c| Value::String(c.into())).collect()),
            None => Err(format!("TypeError: {what} is not iterable")),
        },
        _ => Err(format!("TypeError: {what} is not iterable")),
    }
}

fn quote_shell(value: &Value) -> Result<String, String> {
    let s = as_string(value).ok_or("TypeError: value.replaceAll is not a function")?;
    Ok(format!("'{}'", s.replace('\'', "'\\''")))
}

fn is_js_space_or_nul(c: char) -> bool {
    c == '\0' || is_js_space(c)
}

/// Port of `agentScopeLauncherScript` (`packages/shared/src/AgentScope.ts:114`).
pub fn agent_scope_launcher_script(launch: serde_json::Value) -> Result<String, String> {
    if launch.is_null() || is_undefined(&launch) {
        return Err("TypeError: Cannot read properties of null (reading 'command')".into());
    }
    let mut parts = vec![prop(&launch, "command")];
    parts.extend(spread(&prop(&launch, "args"), "launch.args")?);
    let command = parts
        .iter()
        .map(quote_shell)
        .collect::<Result<Vec<_>, _>>()?
        .join(" ");
    let shell = prop(&launch, "shell");
    let interpreter = if shell.is_null() || is_undefined(&shell) {
        DEFAULT_SHELL.to_string()
    } else {
        let shell = as_string(&shell).ok_or("TypeError: shell.startsWith is not a function")?;
        if shell.starts_with('/') && !shell.contains(is_js_space_or_nul) {
            shell
        } else {
            DEFAULT_SHELL.to_string()
        }
    };
    Ok(format!("#!{interpreter}\nexec {command} \"$@\"\n"))
}

/// Port of `agentScopeCommand` (`packages/shared/src/AgentScope.ts:122`).
pub fn agent_scope_command(input: serde_json::Value) -> Result<serde_json::Value, String> {
    if input.is_null() || is_undefined(&input) {
        return Err(
            "TypeError: Cannot destructure property 'command' of 'input' as it is null.".into(),
        );
    }
    let command = prop(&input, "command");
    let args = prop(&input, "args");
    let scope = prop(&input, "scope");
    let shell = match prop(&input, "shell") {
        s if is_undefined(&s) => Value::String(DEFAULT_SHELL.into()), // destructuring default: undefined only, not null
        s => s,
    };
    let mut out_args: Vec<Value>;
    if is_undefined(&scope) {
        out_args = vec![
            "-c".into(),
            launch_script().into(),
            "t3-agent".into(),
            command,
        ];
        out_args.extend(spread(&args, "args")?);
    } else {
        if scope.is_null() {
            return Err("TypeError: Cannot read properties of null (reading 'runtimeDir')".into());
        }
        out_args = vec![
            "-c".into(),
            scoped_launch_script().into(),
            "t3-agent".into(),
            prop(&scope, "runtimeDir"),
            prop(&scope, "systemdRun"),
            "--user".into(),
            "--scope".into(),
            "--quiet".into(),
            format!("--slice={}", js_string(&prop(&scope, "slice"))).into(),
            format!("--unit={}", js_string(&prop(&scope, "unit"))).into(),
        ];
        out_args.extend(spread(&prop(&scope, "options"), "scope.options")?);
        out_args.push("--".into());
        out_args.push(command);
        out_args.extend(spread(&args, "args")?);
    }
    let mut out = Map::new();
    out.insert("command".into(), shell.clone());
    out.insert("args".into(), Value::Array(out_args));
    out.insert("shell".into(), shell);
    Ok(Value::Object(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn quotes_single_quotes_for_sh() {
        assert_eq!(quote_shell(&json!("it's")), Ok("'it'\\''s'".to_string()));
    }

    #[test]
    fn null_shell_is_kept_but_missing_shell_defaults() {
        let with_null = agent_scope_command(json!({"command": "x", "args": [], "shell": null}));
        assert_eq!(with_null.map(|v| v["shell"].clone()), Ok(Value::Null));
        let missing = agent_scope_command(json!({"command": "x", "args": []}));
        assert_eq!(missing.map(|v| v["shell"].clone()), Ok(json!("/bin/sh")));
    }
}

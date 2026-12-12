mod auth;
mod auth_access;
mod auth_write;
mod commit_command;
mod dispatch;
#[allow(dead_code)] // cut-over groundwork (ADR-043): nothing serves from it yet.
mod event_store;
mod lifecycle;
#[allow(dead_code)] // cut-over groundwork (ADR-045): nothing serves from it yet.
mod maintenance;
mod orchestration_schema;
mod original;
#[allow(dead_code)] // cut-over groundwork (ADR-042): nothing serves from it yet.
mod persistence;
mod project_commands;
mod project_commit;
mod project_service;
mod project_shell;
mod projection;
#[allow(dead_code)] // cut-over groundwork (ADR-044): nothing serves from it yet.
mod projection_writer;
mod repository_identity;
mod rpc;
mod schema;
mod shell;
mod shell_stream;
mod thread_projection;
mod thread_search;
mod thread_updates;
mod thread_stream;
mod thread_window;
mod units;
mod upgrade;
mod wire_projection;

use std::net::SocketAddr;

use axum::serve::ListenerExt;
use original::shutdown_signal;

#[tokio::main]
async fn main() {
    original::report_fallbacks();
    // `--desktop <state folder>` and `--port <n>` are the front door's; the rest go to the original.
    let (mut desktop, mut port_arg, mut rest) = (None, None, Vec::new());
    let mut args = std::env::args_os().skip(1);
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("--desktop") => {
                desktop = args
                    .next()
                    .map(|d| std::path::absolute(&d).unwrap_or(d.into()).into_os_string())
            }
            Some(flag) if flag == "--bootstrap-fd" || flag.starts_with("--bootstrap-fd=") => {
                // ADR-038: no real secret is read or forwarded before cut-over.
                eprintln!("t3: --bootstrap-fd is not supported behind the front door (ADR-038): the original gets a throwaway bootstrap from the launcher. Use --desktop <fixture folder> to start in desktop mode.");
                std::process::exit(2);
            }
            Some(flag) if flag == "--base-dir" || flag.starts_with("--base-dir=") => {
                // ADR-037: the original runs on a fresh temp state folder, never a real one.
                eprintln!("t3: --base-dir is not supported behind the front door (ADR-037): it runs the original on its own temporary state folder, never a real one. Use --desktop <fixture folder> to start from a copy.");
                std::process::exit(2);
            }
            Some("--port") => port_arg = args.next().and_then(|p| p.to_str()?.parse().ok()),
            _ => rest.push(arg),
        }
    }
    let port = port_arg
        .or_else(|| std::env::var("PORT").ok()?.parse().ok())
        .unwrap_or(8080);
    // The original's own lifecycle events have this mode; any flag, env override or
    // dev server could change them (ADR-029).
    let lifecycle_ours = desktop.is_some()
        && rest.is_empty()
        && [
            "T3CODE_MODE",
            "T3CODE_AUTO_BOOTSTRAP_PROJECT_FROM_CWD",
            "VITE_DEV_SERVER_URL",
        ]
        .iter()
        .all(|name| std::env::var_os(name).is_none());
    let started = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let original = original::Original::start(desktop, port, rest).await;
    if lifecycle_ours {
        lifecycle::capture(
            &original.home,
            std::path::Path::new(original::ROOT),
            &started,
        );
    }
    let mut routes = units::router();
    // Kill switch, as `app wire` writes them: RUST_ANYTHING_UNIT_AUTH=original.
    if std::env::var("RUST_ANYTHING_UNIT_AUTH").as_deref() != Ok("original") {
        routes = auth::router().merge(routes);
    }
    if std::env::var("RUST_ANYTHING_UNIT_WS").as_deref() != Ok("original") {
        routes = axum::Router::new()
            .route("/ws", axum::routing::any(rpc::socket))
            .route(
                "/.well-known/t3/environment",
                axum::routing::any(lifecycle::descriptor_route),
            )
            .merge(routes);
    }
    let app = routes.with_state(original.clone());
    // shortcut: loopback only, like `t3` without --host/--lan; pass those flags through once the CLI is ported.
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], port)))
        .await
        .expect("binding the port");
    let listener = listener.tap_io(|tcp| {
        let _ = tcp.set_nodelay(true);
    });
    let serving = axum::serve(listener, app).with_graceful_shutdown(shutdown_signal());
    tokio::select! {
        served = std::future::IntoFuture::into_future(serving) => served.expect("serving"),
        () = async {
            shutdown_signal().await;
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        } => {}
    }
    original.stop();
}

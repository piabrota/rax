//! The `rax` command line, a port of AX's `ax` CLI: the same commands, flags,
//! output and tunnels, so scripts written for `ax` work with `rax`.

pub mod args;
pub mod commands;
pub mod describe;
pub mod format;
mod installer;
mod logs;
pub mod router_tls;
pub mod trace;
pub mod tunnel;
pub mod version;

/// An error to print as `Error: ...` before exiting with status 1.
pub type Error = String;

pub const USAGE: &str = r#"RAX CLI - Autonomous agent execution control

Usage:
  rax [command] [flags]

Available Commands:
  create -f <file|URL>     Create resources (tasks, workspaces, gateways, models) from a file, URL, or stdin
  get tasks               List tasks
  get task <name>         Get a specific task
  get workspaces          List workspaces
  get workspace <name>    Get a specific workspace
  get gateways            List gateways
  get gateway <name>      Get a specific gateway
  get models              List models
  get model <name>        Get a specific model
                          (get prints a table; -o json or -o yaml prints every field)
  logs <task-name> -f     Follow live output (-o json for one JSON object per line)
  describe task <name>    Show detailed information about a task
  describe workspace <name> Show detailed information about a workspace
  describe gateway <name> Show detailed information about a gateway
  describe model <name>   Show detailed information about a model
  ssh <task-name> [-- cmd] Run a command or shell inside the running task container
                          (Ctrl-C is forwarded; press it twice quickly, or Ctrl-\, to exit locally)
  suspend task <name>     Suspend execution of a task and checkpoint state
  resume task <name>      Resume execution of a suspended task
  promote task <name> --to <context> Promote a task to another cluster
  delete task <name>      Delete a task
  delete workspace <name> Delete a workspace
  delete gateway <name>   Delete a gateway
  delete model <name>     Delete a model
  ctx, context [name]     List or switch active Kubernetes context
  tunnel <list|stop>      Manage background tunnels to Kubernetes clusters
  install                 Install or upgrade RAX on Agent Substrate
  uninstall               Remove RAX while preserving PostgreSQL data
  local <start|stop|status|delete> Manage a local Kind environment
  version                 Print RAX version

Flags:
  -a, --atespace string       Task atespace scope (default: "default")
  -n, --namespace string      Kubernetes namespace where AX is installed (default: "ax-system")
  --context string            Kubernetes context (defaults to active kubectx / current-context)
  --server string             AX API server address (default: auto-detected from kube context or $AX_SERVER)
  --trace                     Trace this command and print its trace ID to stderr"#;

/// Runs the CLI on `argv` (without the program name) and returns the exit
/// status.
pub fn run(argv: Vec<String>) -> i32 {
    if argv.is_empty() {
        println!("{USAGE}");
        return 1;
    }
    let opts = args::parse_global_args(&argv);
    if opts.cmd.is_empty() {
        println!("{USAGE}");
        return 1;
    }
    let fail = |e: Error| {
        eprintln!("Error: {}", format::escape(&e));
        1
    };

    let mut get = None;
    let mut logs = None;
    // Validate usage before resolving the server.
    match opts.cmd.as_str() {
        "get" => match args::parse_get(&opts.args) {
            Ok(flags) => get = Some(flags),
            Err(e) => return fail(e),
        },
        "logs" => match logs::parse(&opts.args) {
            Ok(Some(flags)) => logs = Some(flags),
            Ok(None) => {
                println!("{}\n{}", logs::USAGE, logs::HELP);
                return 0;
            }
            Err(e) => return fail(format!("{e}\n{}", logs::USAGE)),
        },
        "version" => {
            println!("rax version {} (API v1alpha1)", version::string());
            return 0;
        }
        "help" | "-h" | "--help" => {
            println!("{USAGE}");
            return 0;
        }
        "ctx" | "context" => {
            return commands::run_context(&opts.kube_context, &opts.args).map_or_else(fail, |_| 0);
        }
        "install" | "uninstall" | "local" => {
            return installer::run(&opts).map_or_else(fail, |_| 0);
        }
        "tunnel" => return commands::run_tunnel(&opts.args).map_or_else(fail, |_| 0),
        "promote" => {
            // Answer help and usage errors before resolving a server.
            match commands::parse_promote_args(&opts.args) {
                Ok(flags) if flags.help => {
                    println!("{}", commands::PROMOTE_USAGE);
                    return 0;
                }
                Ok(_) => {}
                Err(e) => {
                    println!("{}", commands::PROMOTE_USAGE);
                    return fail(e);
                }
            }
        }
        "ssh" => {
            // Answer help and usage errors before resolving the server, which
            // may start a port-forward.
            match args::parse_ssh_args(&opts.args) {
                Ok(parsed) if parsed.help => {
                    println!("{}", args::SSH_USAGE);
                    return 0;
                }
                Ok(_) => {}
                Err(e) => {
                    println!("{}", args::SSH_USAGE);
                    return fail(e);
                }
            }
        }
        _ => {}
    }

    let known = [
        "create", "get", "logs", "describe", "suspend", "resume", "promote", "delete", "ssh",
    ];
    if !known.contains(&opts.cmd.as_str()) {
        eprintln!("unknown command: {}", opts.cmd);
        println!("{USAGE}");
        return 1;
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("building the tokio runtime");
    let trace = trace::start(&opts.cmd, opts.trace, rt.handle());
    // Ends the trace, if any, and prints the error.
    let finish = |result: Result<(), Error>| {
        if let Some(t) = &trace {
            t.end(result.as_ref().err().map(String::as_str));
        }
        result.map_or_else(fail, |_| 0)
    };

    let step = trace
        .as_ref()
        .map_or_else(trace::Step::none, |t| t.step("resolve ax-server address"));
    let resolved = tunnel::ensure_server_url(tunnel::Options {
        server_url: opts.server.clone(),
        context: opts.kube_context.clone(),
        namespace: opts.namespace.clone(),
        ..Default::default()
    });
    step.end(resolved.as_ref().err().map(String::as_str));
    let server = match resolved {
        Ok(s) => s,
        Err(e) => return finish(Err(e)),
    };

    let atespace = opts.atespace.clone();
    let result = rt.block_on(async {
        match opts.cmd.as_str() {
            "create" => {
                let flag = opts.atespace_explicit.then_some(atespace.as_str());
                commands::run_create(&server, flag, &opts.args).await
            }
            "get" => commands::run_get(&server, &atespace, get.unwrap()).await,
            "logs" => logs::run(&server, &atespace, logs.unwrap()).await,
            "describe" => commands::run_describe(&server, &atespace, &opts.args).await,
            "suspend" => commands::run_suspend(&server, &atespace, &opts.args).await,
            "resume" => commands::run_resume(&server, &atespace, &opts.args).await,
            "promote" => {
                commands::run_promote(
                    &server,
                    &atespace,
                    &opts.kube_context,
                    &opts.namespace,
                    &opts.args,
                )
                .await
            }
            "delete" => commands::run_delete(&server, &atespace, &opts.args).await,
            "ssh" => {
                // ssh leaves through process::exit so a blocked stdin read
                // can't hold the runtime open.
                let result = commands::run_ssh(
                    &server,
                    &atespace,
                    &opts.kube_context,
                    &opts.namespace,
                    &opts.args,
                )
                .await;
                let code = match result {
                    // The remote command's exit code is the CLI's.
                    Ok(code) => {
                        if let Some(t) = &trace {
                            let err = format!("remote command exited with code {code}");
                            t.end((code != 0).then_some(err.as_str()));
                        }
                        code
                    }
                    Err(e) => finish(Err(e)),
                };
                std::process::exit(code);
            }
            _ => unreachable!(),
        }
    });
    finish(result)
}

//! Follow a live task without starting or resuming it.

use crate::{Error, commands::client};
use rax_api::v1alpha1::{StreamTaskLogsRequest, StreamTaskLogsResponse};
use std::io::Write;
use tokio::signal::unix::{SignalKind, signal};

pub const USAGE: &str = "Usage: rax logs <task-name> -f [-a <atespace>] [-o json]";
pub const HELP: &str = "
Follow live output until the task stops running or you press Ctrl-C.
Following never resumes a suspended task. The server must run with --enable-task-logs.

  -f, --follow       Follow live output (required)
  -o, --output json  Emit one JSON object per line with container, line and optional timestamp
  --json             Alias for -o json";

pub struct Logs<'a> {
    task: &'a str,
    json: bool,
}

pub fn parse(args: &[String]) -> Result<Option<Logs<'_>>, Error> {
    let mut names = Vec::new();
    let mut follow = false;
    let mut json = false;
    let mut args = args.iter().map(String::as_str);
    while let Some(arg) = args.next() {
        match arg {
            "-h" | "--help" => return Ok(None),
            "-f" | "--follow" => follow = true,
            "--json" => json = true,
            flag if flag.starts_with('-') => {
                let value = crate::args::output_value(flag, &mut args)?;
                if value != "json" {
                    return Err(format!(
                        "unsupported output format {value:?} (expected: json)"
                    ));
                }
                json = true;
            }
            name => names.push(name),
        }
    }
    let task = match names.as_slice() {
        [] => return Err("missing task name".into()),
        [name] | ["task" | "tasks", name] => *name,
        _ => return Err(format!("want one task name, got {names:?}")),
    };
    if !follow {
        return Err("rax logs shows only live output; add -f to follow the task".into());
    }
    Ok(Some(Logs { task, json }))
}

fn stream_error(status: tonic::Status) -> Error {
    if status.code() == tonic::Code::Unimplemented {
        return "this server does not serve task logs; an operator turns them on with --enable-task-logs".into();
    }
    format!(
        "following task logs: {}",
        rax_guest::client::go_status(&status)
    )
}

fn write_line(
    mut out: impl Write,
    line: StreamTaskLogsResponse,
    json: bool,
) -> std::io::Result<()> {
    if json {
        #[derive(serde::Serialize)]
        struct Record {
            #[serde(skip_serializing_if = "Option::is_none")]
            timestamp: Option<String>,
            container: String,
            line: String,
        }
        let timestamp = line
            .timestamp
            .and_then(|t| chrono::DateTime::from_timestamp(t.seconds, t.nanos as u32))
            .map(|t| {
                let stamp = t.format("%Y-%m-%dT%H:%M:%S.%f").to_string();
                format!("{}Z", stamp.trim_end_matches('0').trim_end_matches('.'))
            });
        serde_json::to_writer(
            &mut out,
            &Record {
                timestamp,
                container: line.container,
                line: line.line,
            },
        )?;
    } else {
        out.write_all(line.line.as_bytes())?;
    }
    writeln!(out)
}

pub async fn run(server: &str, atespace: &str, flags: Logs<'_>) -> Result<(), Error> {
    let mut term = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
    let follow = async {
        let mut stream = client(server)?
            .stream_task_logs(StreamTaskLogsRequest {
                atespace: atespace.into(),
                name: flags.task.into(),
            })
            .await
            .map_err(stream_error)?
            .into_inner();
        while let Some(line) = stream.message().await.map_err(stream_error)? {
            write_line(std::io::stdout().lock(), line, flags.json)
                .map_err(|e| format!("writing output: {e}"))?;
        }
        eprintln!(
            "task {:?} is no longer running; the log stream ended",
            flags.task
        );
        Ok(())
    };
    tokio::select! {
        result = follow => result,
        result = tokio::signal::ctrl_c() => result.map_err(|e| e.to_string()),
        _ = term.recv() => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_preserves_missing_time_and_epoch() {
        let mut out = Vec::new();
        for timestamp in [
            None,
            Some(Default::default()),
            Some(pbjson_types::Timestamp {
                seconds: 0,
                nanos: 123_400_000,
            }),
        ] {
            write_line(
                &mut out,
                StreamTaskLogsResponse {
                    timestamp,
                    container: "agent".into(),
                    line: "<x>".into(),
                },
                true,
            )
            .unwrap();
        }
        assert_eq!(
            String::from_utf8(out).unwrap(),
            r#"{"container":"agent","line":"<x>"}
{"timestamp":"1970-01-01T00:00:00Z","container":"agent","line":"<x>"}
{"timestamp":"1970-01-01T00:00:00.1234Z","container":"agent","line":"<x>"}
"#
        );
    }
}

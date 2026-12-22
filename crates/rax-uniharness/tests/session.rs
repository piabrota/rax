use rax_api::v1alpha1::{agent_service_server::AgentService, *};
use rax_uniharness::Harness;
use tonic::Request;

#[tokio::test]
async fn session_creation_and_validation() {
    let harness = Harness::new(
        "codex",
        ".".into(),
        None,
        std::time::Duration::from_secs(10),
    )
    .unwrap();
    let req = CreateSessionRequest {
        session_id: "448700fe-a3c2-45ac-a17d-bb80bbcc38e9".into(),
        ..Default::default()
    };
    let session = harness
        .create_session(Request::new(req.clone()))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(session.state(), SessionState::Idle);
    assert_eq!(session.atespace, "default");
    assert_eq!(
        harness
            .create_session(Request::new(req.clone()))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::AlreadyExists
    );
    let request = SendEventsRequest {
        session_id: session.id,
        permission_mode: i32::MAX,
        event: Some(send_events_request::Event::Input(InputEvent {
            text: "Hello".into(),
        })),
        ..Default::default()
    };
    assert_eq!(
        harness
            .send_events(Request::new(request))
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );
}

#[cfg(unix)]
mod provider_fixture {
    use std::{
        net::SocketAddr, os::unix::fs::PermissionsExt, path::Path, process::Stdio, time::Duration,
    };

    use rax_api::v1alpha1::{agent_service_client::AgentServiceClient, event::Type, *};
    use tokio::{
        io::{AsyncBufReadExt, BufReader},
        process::{Child, Command},
        sync::oneshot,
    };
    use tonic::{Streaming, transport::Channel};

    async fn connect(dir: &Path) -> (Child, AgentServiceClient<Channel>) {
        connect_with_args(dir, &["--agent-idle-timeout", "0"]).await
    }

    async fn connect_with_args(dir: &Path, extra: &[&str]) -> (Child, AgentServiceClient<Channel>) {
        let mut search = vec![dir.to_owned()];
        search.extend(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        ));
        let mut child = Command::new(env!("CARGO_BIN_EXE_rax-uniharness"))
            .args([
                "--addr",
                "127.0.0.1:0",
                "--agent",
                "codex",
                "--run-timeout",
                "10",
            ])
            .args(extra)
            .arg("--config-dir")
            .arg(dir.join("config"))
            .arg("--workdir")
            .arg(dir)
            .env("PATH", std::env::join_paths(search).unwrap())
            .env("NO_COLOR", "1")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let (listening, address) = oneshot::channel();
        tokio::spawn(async move {
            let mut listening = Some(listening);
            while let Ok(Some(line)) = lines.next_line().await {
                if line.contains("session harness listening")
                    && let Some(address) = line
                        .split_whitespace()
                        .find_map(|field| field.strip_prefix("addr=")?.parse::<SocketAddr>().ok())
                    && let Some(listening) = listening.take()
                {
                    let _ = listening.send(address);
                }
                eprintln!("{line}");
            }
        });
        let address = tokio::time::timeout(Duration::from_secs(5), address)
            .await
            .expect("harness starts")
            .expect("harness reports listening address");
        let client = AgentServiceClient::connect(format!("http://{address}"))
            .await
            .expect("connecting to harness");
        (child, client)
    }

    async fn next(stream: &mut Streaming<Event>) -> Event {
        tokio::time::timeout(Duration::from_secs(5), stream.message())
            .await
            .expect("event arrives")
            .unwrap()
            .expect("stream still open")
    }

    #[tokio::test]
    async fn bypass_turn_keeps_workspace_sandbox_and_declines_unexpected_approval() {
        let dir = tempfile::tempdir().unwrap();
        let provider = dir.path().join("codex");
        std::fs::write(&provider, r#"#!/bin/sh
set -eu
[ "$1" = app-server ]
IFS= read -r initialize
echo '{"id":1,"result":{}}'
IFS= read -r initialized
IFS= read -r thread
case "$thread" in *'"approvalPolicy":"never"'*'"sandbox":"workspace-write"'*) ;; *) exit 1;; esac
echo '{"id":2,"result":{"thread":{"id":"native"}}}'
IFS= read -r turn
echo '{"id":3,"result":{}}'
echo '{"id":"approval","method":"item/commandExecution/requestApproval","params":{"threadId":"native","command":"fixture-only"}}'
IFS= read -r approval
case "$approval" in *'"decision":"decline"'*) ;; *) exit 1;; esac
echo '{"method":"item/completed","params":{"threadId":"native","item":{"id":"text","type":"agentMessage","text":"approval was declined"}}}'
echo '{"method":"turn/completed","params":{"threadId":"native","turn":{"status":"completed"}}}'
"#).unwrap();
        std::fs::set_permissions(provider, std::fs::Permissions::from_mode(0o700)).unwrap();
        let (_server, mut client) = connect(dir.path()).await;
        let id = client
            .create_session(CreateSessionRequest::default())
            .await
            .unwrap()
            .into_inner()
            .id;
        let mut stream = client
            .stream_events(StreamEventsRequest {
                session_id: id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        client
            .send_events(SendEventsRequest {
                session_id: id,
                permission_mode: PermissionMode::Bypass as i32,
                event: Some(send_events_request::Event::Input(InputEvent {
                    text: "fixture".into(),
                })),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            matches!(next(&mut stream).await.r#type, Some(Type::State(state)) if state.state() == SessionState::Running)
        );
        assert!(matches!(
            next(&mut stream).await.r#type,
            Some(Type::Input(_))
        ));
        assert!(
            matches!(next(&mut stream).await.r#type, Some(Type::Output(output)) if output.text == "approval was declined")
        );
        assert!(
            matches!(next(&mut stream).await.r#type, Some(Type::State(state)) if state.state() == SessionState::Idle && state.error.is_empty())
        );
    }

    #[tokio::test]
    async fn codex_lifecycle_replays_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let provider = dir.path().join("codex");
        std::fs::write(&provider, r#"#!/bin/sh
set -eu
[ "$1" = app-server ]
IFS= read -r initialize
case "$initialize" in *'"method":"initialize"'*) ;; *) exit 1;; esac
echo '{"id":1,"result":{}}'
IFS= read -r initialized
IFS= read -r thread
case "$thread" in
  *'"method":"thread/start"'*) ;;
  *'"method":"thread/resume"'*'"threadId":"native-42"'*) ;;
  *) exit 1 ;;
esac
echo '{"id":2,"result":{"thread":{"id":"native-42"}}}'
IFS= read -r turn
case "$turn" in
  *'"method":"thread/compact/start"'*)
    echo '{"id":3,"result":{}}'
    echo '{"method":"turn/completed","params":{"threadId":"native-42","turn":{"status":"completed"}}}'
    exit 0 ;;
  *'"method":"turn/start"'*) ;;
  *) exit 1 ;;
esac
echo '{"id":3,"result":{}}'
echo '{"id":"approval","method":"item/commandExecution/requestApproval","params":{"threadId":"native-42","command":"pwd"}}'
IFS= read -r permission
case "$permission" in *'"decision":"decline"'*) ;; *) exit 1;; esac
echo '{"method":"item/completed","params":{"threadId":"native-42","item":{"id":"msg","type":"agentMessage","text":"fixture output"}}}'
echo '{"method":"thread/tokenUsage/updated","params":{"threadId":"native-42","tokenUsage":{"last":{"inputTokens":4,"outputTokens":2,"totalTokens":6}}}}'
echo '{"method":"turn/completed","params":{"threadId":"native-42","turn":{"status":"completed"}}}'
"#).unwrap();
        std::fs::set_permissions(provider, std::fs::Permissions::from_mode(0o700)).unwrap();
        let (mut server, mut client) = connect(dir.path()).await;
        let id = client
            .create_session(CreateSessionRequest::default())
            .await
            .unwrap()
            .into_inner()
            .id;
        let mut stream = client
            .stream_events(StreamEventsRequest {
                session_id: id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();

        let send = SendEventsRequest {
            session_id: id.clone(),
            event: Some(send_events_request::Event::Input(InputEvent {
                text: "Hello".into(),
            })),
            ..Default::default()
        };
        assert_eq!(
            client
                .send_events(send.clone())
                .await
                .unwrap()
                .into_inner()
                .state(),
            SessionState::Running
        );
        assert!(
            matches!(next(&mut stream).await.r#type, Some(Type::State(state)) if state.state() == SessionState::Running)
        );
        assert!(
            matches!(next(&mut stream).await.r#type, Some(Type::Input(input)) if input.text == "Hello")
        );
        let Some(Type::PermissionRequest(permission)) = next(&mut stream).await.r#type else {
            panic!("expected permission request")
        };
        let approval = permission.request.unwrap();
        assert_eq!(approval.title, "pwd");
        assert_eq!(
            client.send_events(send.clone()).await.unwrap_err().code(),
            tonic::Code::FailedPrecondition
        );
        client
            .answer_permission(AnswerPermissionRequest {
                session_id: id.clone(),
                id: approval.id,
                decision: PermissionDecision::Deny as i32,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            matches!(next(&mut stream).await.r#type, Some(Type::PermissionResponse(response)) if response.decision() == PermissionDecision::Deny)
        );
        let output = next(&mut stream).await;
        assert!(
            matches!(output.r#type, Some(Type::Output(output)) if output.text == "fixture output")
        );
        let last = next(&mut stream).await;
        assert!(
            matches!(last.r#type.as_ref(), Some(Type::State(state)) if state.state() == SessionState::Idle && state.usage.is_some_and(|usage| usage.total_tokens == 6))
        );
        server.kill().await.unwrap();

        let (_server, mut client) = connect(dir.path()).await;
        let mut stream = client
            .stream_events(StreamEventsRequest {
                session_id: id.clone(),
                since_seq: output.seq,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(next(&mut stream).await, last);
        let compact = client
            .compact_session(CompactSessionRequest {
                session_id: id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(compact.state(), SessionState::Idle);
        assert!(compact.error.is_empty(), "{}", compact.error);
        for _ in 0..2 {
            assert!(
                matches!(next(&mut stream).await.r#type, Some(Type::State(state)) if state.compaction)
            );
        }
        client.send_events(send).await.unwrap();
        next(&mut stream).await;
        next(&mut stream).await;
        assert!(matches!(
            next(&mut stream).await.r#type,
            Some(Type::PermissionRequest(_))
        ));
        client
            .cancel_session(CancelSessionRequest {
                session_id: id.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            matches!(next(&mut stream).await.r#type, Some(Type::PermissionResponse(response)) if response.decision() == PermissionDecision::Deny)
        );
        assert!(
            matches!(next(&mut stream).await.r#type, Some(Type::Error(error)) if error.text == "turn canceled")
        );
        assert!(
            matches!(next(&mut stream).await.r#type, Some(Type::State(state)) if state.state() == SessionState::Idle)
        );

        client
            .delete_session(DeleteSessionRequest {
                session_id: id,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            matches!(next(&mut stream).await.r#type, Some(Type::State(state)) if state.state() == SessionState::Closed)
        );
        assert!(stream.message().await.unwrap().is_none());
    }
    #[tokio::test]
    async fn claude_and_acp_emit_output() {
        let dir = tempfile::tempdir().unwrap();
        let claude = dir.path().join("claude");
        std::fs::write(&claude, r#"#!/bin/sh
set -eu
IFS= read -r input
case "$input" in *'"role":"user"'*'"content":"Hello"'*) ;; *) exit 1;; esac
echo '{"type":"assistant","session_id":"claude-native","message":{"content":[{"type":"thinking","thinking":"considering input"},{"type":"text","text":"claude output"}]}}'
echo '{"type":"result","session_id":"claude-native","subtype":"success","is_error":false,"usage":{"input_tokens":4,"output_tokens":2}}'
"#).unwrap();
        std::fs::set_permissions(claude, std::fs::Permissions::from_mode(0o700)).unwrap();
        let agy = dir.path().join("agy");
        std::fs::write(&agy, r#"#!/bin/sh
set -eu
[ "$1" = acp ]
IFS= read -r initialize
case "$initialize" in *'"method":"initialize"'*'"jsonrpc":"2.0"'*) ;; *) exit 1;; esac
echo '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1}}'
IFS= read -r session
case "$session" in *'"method":"session/new"'* | *'"method":"session/resume"'*) ;; *) exit 1;; esac
echo '{"jsonrpc":"2.0","id":2,"result":{"sessionId":"agy-native"}}'
IFS= read -r turn
case "$turn" in *'"method":"session/prompt"'*'"text":"Hello"'*) ;; *) exit 1;; esac
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"agy-native","update":{"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":"considering input"}}}}'
echo '{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"agy-native","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"agy output"}}}}'
echo '{"jsonrpc":"2.0","id":3,"result":{"stopReason":"end_turn","usage":{"inputTokens":4,"outputTokens":2,"totalTokens":6}}}'
"#).unwrap();
        std::fs::set_permissions(agy, std::fs::Permissions::from_mode(0o700)).unwrap();

        let (_server, mut client) = connect(dir.path()).await;
        for agent in ["claude", "agy"] {
            let id = client
                .create_session(CreateSessionRequest {
                    agent: agent.into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner()
                .id;
            let mut stream = client
                .stream_events(StreamEventsRequest {
                    session_id: id.clone(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            // The offline ACP provider implements resume but has no mode configuration RPC.
            let turns = if agent == "agy" { 2 } else { 1 };
            for _ in 0..turns {
                client
                    .send_events(SendEventsRequest {
                        session_id: id.clone(),
                        event: Some(send_events_request::Event::Input(InputEvent {
                            text: "Hello".into(),
                        })),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                next(&mut stream).await;
                next(&mut stream).await;
                let event = next(&mut stream).await;
                assert!(matches!(event.r#type, Some(Type::Thinking(_))), "{event:?}");
                assert!(
                    matches!(next(&mut stream).await.r#type, Some(Type::Output(event)) if event.text == format!("{agent} output"))
                );
                let event = next(&mut stream).await;
                assert!(
                    matches!(event.r#type, Some(Type::State(state)) if state.state() == SessionState::Idle && state.usage.is_some_and(|usage| usage.total_tokens == 6))
                );
            }
        }
    }

    async fn expect_process_exit(pid: i32) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if unsafe { libc::kill(pid, 0) } != 0 {
                    assert_eq!(
                        std::io::Error::last_os_error().raw_os_error(),
                        Some(libc::ESRCH)
                    );
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("provider process exits");
    }

    #[tokio::test]
    async fn providers_reuse_processes_until_idle() {
        let dir = tempfile::tempdir().unwrap();
        let fixture = r#"#!/bin/sh
set -eu
provider=${0##*/}
if [ -f "$provider.pid" ]; then
    resumed=yes
else
    resumed=no
fi
echo "$$" > "$provider.pid"
request_id() {
    value=${1#*'"id":'}
    printf %s "${value%%,*}"
}
case "$provider" in
  agy)
    IFS= read -r initialize
    echo '{"id":1,"result":{"protocolVersion":1}}'
    IFS= read -r opened
    case "$resumed:$opened" in
        no:*'"method":"session/new"'*|yes:*'"method":"session/resume"'*'"sessionId":"fixture"'*) ;;
        *) exit 1 ;;
    esac
    echo '{"id":2,"result":{"sessionId":"fixture"}}'
    ;;
  codex)
    IFS= read -r initialize
    echo '{"id":1,"result":{}}'
    IFS= read -r initialized
    IFS= read -r opened
    case "$resumed:$opened" in
        no:*'"method":"thread/start"'*|yes:*'"method":"thread/resume"'*'"threadId":"fixture"'*) ;;
        *) exit 1 ;;
    esac
    echo '{"id":2,"result":{"thread":{"id":"fixture"}}}'
    ;;
  claude)
    if [ "$resumed" = yes ]; then
        case " $* " in *" --resume fixture "*) ;; *) exit 1 ;; esac
    fi
    ;;
esac
turn=0
while IFS= read -r input; do
  if [ "$provider" = agy ]; then
    case "$input" in
      *'"method":"session/set_mode"'*'"modeId":"accept-edits"'*)
        echo '{"id":'"$(request_id "$input")"',"result":{}}'
        continue
        ;;
    esac
  fi
  turn=$((turn + 1))
  case "$provider" in
    agy)
      case "$input" in *'"method":"session/prompt"'*) ;; *) exit 1 ;; esac
      echo '{"method":"session/update","params":{"sessionId":"fixture","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"'"$turn"'"}}}}'
      echo '{"id":'"$(request_id "$input")"',"result":{"stopReason":"end_turn"}}'
      ;;
    claude)
      echo '{"type":"assistant","session_id":"fixture","message":{"content":[{"type":"text","text":"'"$turn"'"}]}}'
      echo '{"type":"result","subtype":"success","session_id":"fixture"}'
      ;;
    codex)
      case "$input" in *'"method":"turn/start"'*|*'"method":"thread/compact/start"'*) ;; *) exit 1 ;; esac
      echo '{"id":'"$(request_id "$input")"',"result":{}}'
      echo '{"method":"item/completed","params":{"threadId":"fixture","item":{"id":"message","type":"agentMessage","text":"'"$turn"'"}}}'
      echo '{"method":"turn/completed","params":{"threadId":"fixture","turn":{"status":"completed"}}}'
      ;;
  esac
done
"#;
        for agent in ["agy", "claude", "codex"] {
            let executable = dir.path().join(agent);
            std::fs::write(&executable, fixture).unwrap();
            std::fs::set_permissions(executable, std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        let (_server, mut client) =
            connect_with_args(dir.path(), &["--agent-idle-timeout", "1"]).await;
        for agent in ["agy", "claude", "codex"] {
            let id = client
                .create_session(CreateSessionRequest {
                    agent: agent.into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner()
                .id;
            let mut stream = client
                .stream_events(StreamEventsRequest {
                    session_id: id.clone(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            let pid_file = dir.path().join(format!("{agent}.pid"));
            let pid = || {
                std::fs::read_to_string(&pid_file)
                    .unwrap()
                    .trim()
                    .parse::<i32>()
                    .unwrap()
            };
            let mut before_mode_change = None;
            for (index, (mode, expected)) in [
                (PermissionMode::Ask, "1"),
                (PermissionMode::Ask, "2"),
                (PermissionMode::Ask, "1"),
                (PermissionMode::AcceptEdits, "1"),
            ]
            .into_iter()
            .enumerate()
            {
                client
                    .send_events(SendEventsRequest {
                        session_id: id.clone(),
                        permission_mode: mode as i32,
                        event: Some(send_events_request::Event::Input(InputEvent {
                            text: "Hello".into(),
                        })),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                next(&mut stream).await;
                next(&mut stream).await;
                let output = next(&mut stream).await;
                assert!(
                    matches!(&output.r#type, Some(Type::Output(event)) if event.text == expected),
                    "{agent} turn {expected}: {output:?}"
                );
                assert!(
                    matches!(next(&mut stream).await.r#type, Some(Type::State(state)) if state.state() == SessionState::Idle)
                );
                match index {
                    1 => expect_process_exit(pid()).await,
                    2 => before_mode_change = Some(pid()),
                    3 => {
                        let previous = before_mode_change.unwrap();
                        assert_ne!(
                            previous,
                            pid(),
                            "{agent} must restart for a new permission mode"
                        );
                        expect_process_exit(previous).await;
                    }
                    _ => {}
                }
            }
            let warm_pid = pid();
            let compact = client
                .compact_session(CompactSessionRequest {
                    session_id: id.clone(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_inner();
            assert!(
                compact.error.is_empty(),
                "{agent} compaction: {}",
                compact.error
            );
            assert!(
                matches!(next(&mut stream).await.r#type, Some(Type::State(state)) if state.compaction)
            );
            assert!(
                matches!(next(&mut stream).await.r#type, Some(Type::Output(event)) if event.text == "2")
            );
            assert!(
                matches!(next(&mut stream).await.r#type, Some(Type::State(state)) if state.compaction)
            );
            assert_eq!(
                pid(),
                warm_pid,
                "{agent} keeps its warm process for compaction"
            );
            client
                .delete_session(DeleteSessionRequest {
                    session_id: id,
                    ..Default::default()
                })
                .await
                .unwrap();
            expect_process_exit(pid()).await;
        }
    }
}

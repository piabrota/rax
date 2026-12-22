use std::{collections::HashMap, io, path::PathBuf, process::Stdio, str::FromStr};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
};

use super::*;

#[derive(Clone, Copy, Deserialize, Serialize)]
pub(super) enum Agent {
    Agy,
    Claude,
    Codex,
}

impl FromStr for Agent {
    type Err = &'static str;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "agy" => Ok(Self::Agy),
            "claude" => Ok(Self::Claude),
            "codex" => Ok(Self::Codex),
            _ => Err("unknown agent (expected agy, claude, or codex)"),
        }
    }
}

pub(super) struct Turn {
    pub agent: Agent,
    pub native_id: String,
    pub acp_accept_edits: bool,
    pub model: String,
    pub work_dir: PathBuf,
    pub mode: PermissionMode,
    pub prompt: Option<String>,
}

type Failure = Box<dyn std::error::Error + Send + Sync>;
type RunResult = Result<Option<Usage>, Failure>;

pub(super) struct Worker {
    #[cfg(unix)]
    group: ProcessGroup,
    child: Option<Child>,
    wire: Wire,
    mode: PermissionMode,
    native_id: Option<String>,
}

impl Worker {
    pub(super) fn start(turn: &Turn) -> Result<Self, Failure> {
        let mut cmd = match turn.agent {
            Agent::Agy => {
                let mut cmd = Command::new("agy");
                cmd.arg("acp");
                cmd
            }
            Agent::Claude => {
                let mut cmd = Command::new("claude");
                cmd.args([
                    "-p",
                    "--output-format",
                    "stream-json",
                    "--verbose",
                    "--input-format",
                    "stream-json",
                    "--thinking-display",
                    "summarized",
                    "--permission-prompt-tool",
                    "stdio",
                ]);
                let mode = if matches!(
                    turn.mode,
                    PermissionMode::AcceptEdits | PermissionMode::Bypass
                ) {
                    "acceptEdits"
                } else {
                    "default"
                };
                cmd.args(["--permission-mode", mode]);
                if !turn.native_id.is_empty() {
                    cmd.args(["--resume", &turn.native_id]);
                }
                if !turn.model.is_empty() {
                    cmd.args(["--model", &turn.model]);
                }
                cmd
            }
            Agent::Codex => {
                let mut cmd = Command::new("codex");
                cmd.arg("app-server");
                cmd
            }
        };
        cmd.current_dir(&turn.work_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            // Provider diagnostics may contain credentials. Keep provider stderr off the RPC.
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = cmd.spawn()?;
        #[cfg(unix)]
        let group = ProcessGroup(Some(child.id().expect("running process has a PID") as i32));
        let wire = Wire {
            input: child.stdin.take().expect("piped stdin"),
            output: BufReader::new(child.stdout.take().expect("piped stdout")),
            next_id: 0,
            jsonrpc: matches!(turn.agent, Agent::Agy),
        };
        Ok(Self {
            #[cfg(unix)]
            group,
            child: Some(child),
            wire,
            mode: turn.mode,
            native_id: None,
        })
    }

    pub(super) fn mode(&self) -> PermissionMode {
        self.mode
    }

    pub(super) fn reusable(&mut self, mode: PermissionMode) -> bool {
        match self.child.as_mut().expect("worker owns child").try_wait() {
            Ok(None) => self.mode == mode,
            Ok(Some(_)) => {
                #[cfg(unix)]
                {
                    self.group.0 = None;
                }
                false
            }
            Err(_) => false,
        }
    }

    pub(super) async fn run(&mut self, turn: &Turn, cx: &TurnContext<'_>) -> RunResult {
        let wire = &mut self.wire;
        match turn.agent {
            Agent::Agy => {
                if self.native_id.is_none() {
                    self.native_id = Some(open_acp(wire, turn, cx).await?);
                }
                acp(wire, self.native_id.as_deref().unwrap(), turn, cx).await
            }
            Agent::Claude => claude(wire, turn, cx).await,
            Agent::Codex => {
                if self.native_id.is_none() {
                    self.native_id = Some(open_codex(wire, turn, cx).await?);
                }
                codex(wire, self.native_id.as_deref().unwrap(), turn, cx).await
            }
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        #[cfg(unix)]
        self.group.stop();
        let mut child = self.child.take().expect("worker owns child");
        let _ = child.start_kill();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = child.wait().await;
            });
        }
    }
}

#[cfg(unix)]
struct ProcessGroup(Option<i32>);

#[cfg(unix)]
impl ProcessGroup {
    fn stop(&mut self) {
        // The process is started in its own group. Kill descendants on cancellation as well.
        if let Some(pid) = self.0.take() {
            unsafe {
                libc::kill(-pid, libc::SIGKILL);
            }
        }
    }
}

#[cfg(unix)]
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        self.stop();
    }
}

struct Wire {
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    next_id: i64,
    jsonrpc: bool,
}

impl Wire {
    async fn send(&mut self, mut message: Value) -> Result<(), Failure> {
        if self.jsonrpc {
            message["jsonrpc"] = json!("2.0");
        }
        let mut bytes = serde_json::to_vec(&message)?;
        bytes.push(b'\n');
        self.input.write_all(&bytes).await?;
        Ok(())
    }

    async fn recv(&mut self) -> Result<Value, Failure> {
        const LIMIT: u64 = 16 * 1024 * 1024;
        let mut line = Vec::new();
        loop {
            line.clear();
            let read = (&mut self.output)
                .take(LIMIT)
                .read_until(b'\n', &mut line)
                .await?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "provider exited during the turn",
                )
                .into());
            }
            if read as u64 == LIMIT && line.last() != Some(&b'\n') {
                return Err("provider response exceeded 16 MiB".into());
            }
            if let Ok(value) = serde_json::from_slice(&line) {
                return Ok(value);
            }
        }
    }

    async fn request(&mut self, method: &str, params: Value) -> Result<i64, Failure> {
        self.next_id += 1;
        let id = self.next_id;
        self.send(json!({"id":id,"method":method,"params":params}))
            .await?;
        Ok(id)
    }

    async fn initialization(&mut self, method: &str, params: Value) -> Result<Value, Failure> {
        let id = self.request(method, params).await?;
        loop {
            let message = self.recv().await?;
            if message["id"].as_i64() == Some(id) && message["method"].is_null() {
                return response(&message, method);
            }
            if message["id"].is_number() || message["id"].is_string() {
                self.unsupported(&message["id"]).await?;
            }
        }
    }

    async fn unsupported(&mut self, id: &Value) -> Result<(), Failure> {
        self.send(json!({"id":id,"error":{"code":-32601,"message":"unsupported provider request"}}))
            .await
    }
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn response(message: &Value, operation: &str) -> Result<Value, Failure> {
    if !message["error"].is_null() {
        return Err(format!("{operation}: {}", text(&message["error"]["message"])).into());
    }
    Ok(message["result"].clone())
}

fn output(cx: &TurnContext<'_>, text: &str) {
    if !text.is_empty() {
        cx.emit(Type::Output(OutputEvent { text: text.into() }));
    }
}

fn thinking(cx: &TurnContext<'_>, text: &str) {
    if !text.is_empty() {
        cx.emit(Type::Thinking(ThinkingEvent { text: text.into() }));
    }
}

fn tool_use(cx: &TurnContext<'_>, id: &str, tool: &str, summary: &str) {
    cx.emit(Type::ToolUse(ToolUseEvent {
        call_id: id.into(),
        tool: tool.into(),
        text: summary.into(),
    }));
}

fn tool_done(cx: &TurnContext<'_>, id: &str, tool: &str, is_error: bool) {
    cx.emit(Type::ToolResult(ToolResultEvent {
        call_id: id.into(),
        tool: tool.into(),
        is_error,
    }));
}

fn summary(input: &Value) -> &str {
    ["command", "file_path", "path", "url", "query"]
        .into_iter()
        .find_map(|field| input[field].as_str())
        .unwrap_or("")
}

fn usage(value: &Value, keys: [&str; 4]) -> Option<Usage> {
    let [input, output, cached, total] = keys.map(|key| value[key].as_i64().unwrap_or_default());
    value.is_object().then_some(Usage {
        input_tokens: input,
        output_tokens: output,
        cached_tokens: cached,
        total_tokens: if total == 0 {
            input.saturating_add(output)
        } else {
            total
        },
    })
}

async fn claude(wire: &mut Wire, turn: &Turn, cx: &TurnContext<'_>) -> RunResult {
    let prompt = turn.prompt.as_deref().unwrap_or("/compact");
    wire.send(json!({
        "type":"user","message":{"role":"user","content":prompt},
        "parent_tool_use_id":null,"session_id":"default"
    }))
    .await?;
    let mut tools = HashMap::new();
    let mut has_output = false;
    loop {
        let line = wire.recv().await?;
        if let Some(id) = line["session_id"].as_str().filter(|id| !id.is_empty()) {
            cx.native_id(id);
        }
        match text(&line["type"]) {
            "control_request" => {
                let request = &line["request"];
                let id = &line["request_id"];
                let reply = if request["subtype"] == "can_use_tool" {
                    let input = &request["input"];
                    let (decision, message) = cx
                        .approve(text(&request["tool_name"]), summary(input), input)
                        .await;
                    let result = if decision == PermissionDecision::Allow {
                        json!({"behavior":"allow","updatedInput":input})
                    } else {
                        let message = if message.is_empty() {
                            "Permission denied by the client."
                        } else {
                            &message
                        };
                        json!({"behavior":"deny","message":message})
                    };
                    json!({"subtype":"success","request_id":id,"response":result})
                } else {
                    json!({"subtype":"error","request_id":id,"error":"unsupported control request"})
                };
                wire.send(json!({"type":"control_response","response":reply}))
                    .await?;
            }
            "assistant" | "user" => {
                for block in line["message"]["content"].as_array().into_iter().flatten() {
                    match text(&block["type"]) {
                        "text" if line["type"] == "assistant" => {
                            let value = text(&block["text"]);
                            has_output |= !value.is_empty();
                            output(cx, value);
                        }
                        "thinking" => thinking(cx, text(&block["thinking"])),
                        "tool_use" => {
                            let id = text(&block["id"]);
                            let tool = text(&block["name"]);
                            tools.insert(id.to_owned(), tool.to_owned());
                            tool_use(cx, id, tool, summary(&block["input"]));
                        }
                        "tool_result" => {
                            let id = text(&block["tool_use_id"]);
                            let tool = tools.remove(id).unwrap_or_default();
                            tool_done(cx, id, &tool, block["is_error"] == true);
                        }
                        _ => {}
                    }
                }
            }
            "result" => {
                if line["is_error"] == true || line["subtype"] != "success" {
                    let result = text(&line["result"]);
                    return Err(if result.is_empty() {
                        "Claude turn failed"
                    } else {
                        result
                    }
                    .to_owned()
                    .into());
                }
                if !has_output {
                    output(cx, text(&line["result"]));
                }
                return Ok(usage(
                    &line["usage"],
                    [
                        "input_tokens",
                        "output_tokens",
                        "cache_read_input_tokens",
                        "total_tokens",
                    ],
                ));
            }
            _ => {}
        }
    }
}

async fn open_acp(wire: &mut Wire, turn: &Turn, cx: &TurnContext<'_>) -> Result<String, Failure> {
    let init = wire.initialization("initialize", json!({
        "protocolVersion":1, "clientCapabilities":{"fs":{"readTextFile":false,"writeTextFile":false},"terminal":false}
    })).await?;
    if std::env::var_os("GEMINI_API_KEY").is_some()
        && init["authMethods"]
            .as_array()
            .is_some_and(|methods| methods.iter().any(|m| m["id"] == "gemini-api-key"))
    {
        wire.initialization("authenticate", json!({"methodId":"gemini-api-key"}))
            .await?;
    }
    let cwd = &turn.work_dir;
    let id = if turn.native_id.is_empty() {
        let opened = wire
            .initialization("session/new", json!({"cwd":cwd,"mcpServers":[]}))
            .await?;
        opened["sessionId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("provider returned no session ID")?
            .to_owned()
    } else {
        let params = json!({"sessionId":turn.native_id,"cwd":cwd,"mcpServers":[]});
        if wire
            .initialization("session/resume", params.clone())
            .await
            .is_err()
        {
            wire.initialization("session/load", params).await?;
        }
        turn.native_id.clone()
    };
    cx.native_id(&id);
    let accepts_edits = matches!(
        turn.mode,
        PermissionMode::AcceptEdits | PermissionMode::Bypass
    );
    if accepts_edits {
        cx.acp_accept_edits(true)?;
    }
    // ACP providers can resume in their previous mode. Keep asking by default
    // and require an explicit reset after a request to accept edits.
    if accepts_edits || turn.acp_accept_edits {
        let mode = if accepts_edits {
            "accept-edits"
        } else {
            "default"
        };
        wire.initialization("session/set_mode", json!({"sessionId":id,"modeId":mode}))
            .await?;
        if !accepts_edits {
            cx.acp_accept_edits(false)?;
        }
    }
    if !turn.model.is_empty() {
        wire.initialization(
            "session/set_model",
            json!({"sessionId":id,"modelId":turn.model}),
        )
        .await?;
    }
    Ok(id)
}

async fn acp(wire: &mut Wire, id: &str, turn: &Turn, cx: &TurnContext<'_>) -> RunResult {
    let prompt = turn.prompt.as_deref().unwrap_or("/compact");
    let call = wire
        .request(
            "session/prompt",
            json!({"sessionId":id,"prompt":[{"type":"text","text":prompt}]}),
        )
        .await?;
    let mut tools = HashMap::new();
    loop {
        let line = wire.recv().await?;
        let params = &line["params"];
        match text(&line["method"]) {
            "" if line["id"].as_i64() == Some(call) => {
                let result = response(&line, "session/prompt")?;
                if result["stopReason"] == "refusal" {
                    return Err("agent refused the prompt".into());
                }
                return Ok(usage(
                    &result["usage"],
                    [
                        "inputTokens",
                        "outputTokens",
                        "cachedReadTokens",
                        "totalTokens",
                    ],
                ));
            }
            "session/update" if params["sessionId"] == id => {
                let update = &params["update"];
                let call_id = text(&update["toolCallId"]);
                match text(&update["sessionUpdate"]) {
                    "agent_message_chunk" => output(cx, text(&update["content"]["text"])),
                    "agent_thought_chunk" => thinking(cx, text(&update["content"]["text"])),
                    "tool_call" => {
                        let tool = text(&update["kind"]);
                        tools.insert(call_id.to_owned(), tool.to_owned());
                        tool_use(cx, call_id, tool, text(&update["title"]));
                    }
                    "tool_call_update"
                        if matches!(text(&update["status"]), "completed" | "failed") =>
                    {
                        let tool = tools.remove(call_id).unwrap_or_default();
                        tool_done(cx, call_id, &tool, update["status"] == "failed");
                    }
                    _ => {}
                }
            }
            "session/request_permission" if params["sessionId"] == id && !line["id"].is_null() => {
                let tool = &params["toolCall"];
                let (decision, _) = cx
                    .approve(text(&tool["kind"]), text(&tool["title"]), &tool["rawInput"])
                    .await;
                let kind = if decision == PermissionDecision::Allow {
                    "allow_once"
                } else {
                    "reject_once"
                };
                let option = params["options"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|option| option["kind"] == kind)
                    .and_then(|option| option["optionId"].as_str());
                let outcome = match option {
                    Some(option) => json!({"outcome":"selected","optionId":option}),
                    None => json!({"outcome":"cancelled"}),
                };
                wire.send(json!({"id":line["id"],"result":{"outcome":outcome}}))
                    .await?;
            }
            _ if !line["id"].is_null() => wire.unsupported(&line["id"]).await?,
            _ => {}
        }
    }
}

fn codex_tool(item: &Value) -> Option<(String, String)> {
    let (tool, detail) = match text(&item["type"]) {
        "commandExecution" => ("shell".into(), text(&item["command"]).into()),
        "fileChange" => (
            "file_change".into(),
            item["changes"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|change| change["path"].as_str())
                .collect::<Vec<_>>()
                .join(", "),
        ),
        "mcpToolCall" => (
            format!("{}.{}", text(&item["server"]), text(&item["tool"])),
            String::new(),
        ),
        "webSearch" => ("web_search".into(), text(&item["query"]).into()),
        _ => return None,
    };
    Some((tool, detail))
}

async fn open_codex(wire: &mut Wire, turn: &Turn, cx: &TurnContext<'_>) -> Result<String, Failure> {
    wire.initialization("initialize", json!({
        "clientInfo":{"name":"rax-uniharness","title":"RAX Session Harness","version":env!("CARGO_PKG_VERSION")}
    })).await?;
    wire.send(json!({"method":"initialized"})).await?;
    let mut params =
        json!({"cwd":turn.work_dir,"approvalPolicy":"on-request","sandbox":"workspace-write"});
    if matches!(
        turn.mode,
        PermissionMode::AcceptEdits | PermissionMode::Bypass
    ) {
        params["approvalPolicy"] = json!("never");
    }
    if !turn.model.is_empty() {
        params["model"] = json!(turn.model);
    }
    let method = if turn.native_id.is_empty() {
        "thread/start"
    } else {
        params["threadId"] = json!(turn.native_id);
        "thread/resume"
    };
    let thread = wire.initialization(method, params).await?;
    let id = thread["thread"]["id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("provider returned no thread ID")?;
    cx.native_id(id);
    Ok(id.to_owned())
}

async fn codex(wire: &mut Wire, id: &str, turn: &Turn, cx: &TurnContext<'_>) -> RunResult {
    let call = match &turn.prompt {
        Some(prompt) => {
            wire.request(
                "turn/start",
                json!({"threadId":id,"input":[{"type":"text","text":prompt}]}),
            )
            .await?
        }
        None => {
            wire.request("thread/compact/start", json!({"threadId":id}))
                .await?
        }
    };
    let mut counts = None;
    loop {
        let line = wire.recv().await?;
        let params = &line["params"];
        if params["threadId"].as_str().is_some_and(|other| other != id) {
            if !line["id"].is_null() {
                wire.unsupported(&line["id"]).await?;
            }
            continue;
        }
        match text(&line["method"]) {
            "" if line["id"].as_i64() == Some(call) => {
                response(&line, "starting Codex turn")?;
            }
            "item/started" | "item/completed" => {
                let item = &params["item"];
                let call_id = text(&item["id"]);
                if let Some((tool, detail)) = codex_tool(item) {
                    if line["method"] == "item/started" {
                        tool_use(cx, call_id, &tool, &detail);
                    } else {
                        let failed = matches!(text(&item["status"]), "failed" | "declined")
                            || item["exitCode"].as_i64().is_some_and(|code| code != 0)
                            || !item["error"].is_null();
                        tool_done(cx, call_id, &tool, failed);
                    }
                } else if line["method"] == "item/completed" {
                    match text(&item["type"]) {
                        "agentMessage" => output(cx, text(&item["text"])),
                        "reasoning" => {
                            let field = if item["summary"].as_array().is_some_and(|a| !a.is_empty())
                            {
                                "summary"
                            } else {
                                "content"
                            };
                            thinking(
                                cx,
                                &item[field]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .filter_map(Value::as_str)
                                    .collect::<Vec<_>>()
                                    .join("\n\n"),
                            );
                        }
                        _ => {}
                    }
                }
            }
            "thread/tokenUsage/updated" => {
                counts = usage(
                    &params["tokenUsage"]["last"],
                    [
                        "inputTokens",
                        "outputTokens",
                        "cachedInputTokens",
                        "totalTokens",
                    ],
                );
            }
            "turn/completed" => {
                let turn = &params["turn"];
                if turn["status"] != "completed" {
                    let message = turn["error"]["message"]
                        .as_str()
                        .unwrap_or("Codex turn failed");
                    return Err(message.to_owned().into());
                }
                return Ok(counts);
            }
            "item/commandExecution/requestApproval" | "item/fileChange/requestApproval"
                if !line["id"].is_null() =>
            {
                let tool = if line["method"] == "item/fileChange/requestApproval" {
                    "file_change"
                } else {
                    "shell"
                };
                let (decision, _) = cx.approve(tool, summary(params), params).await;
                let decision = if decision == PermissionDecision::Allow {
                    "accept"
                } else {
                    "decline"
                };
                wire.send(json!({"id":line["id"],"result":{"decision":decision}}))
                    .await?;
            }
            _ if !line["id"].is_null() => wire.unsupported(&line["id"]).await?,
            _ => {}
        }
    }
}

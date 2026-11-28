//! Molecule's built-in tool names as the model sees them: Claude Code's.
//!
//! `moira/*` models can reach Claude through claude-bridge, which presents
//! every request as Claude Code's. Anthropic bills a request whose tools do
//! not look like Claude Code's as third-party "extra usage", and the bridge
//! then fails closed until it is restarted (claude-bridge README). omp's tools
//! carry Claude Code's names. Molecule's built-ins are named by the wasm
//! component, so the runner renames them on the wire: in the tools and the
//! history it sends, and back in the tool calls the model answers with.

use molecule_host::hooks::{ChatRequest, Completion, ModelCompletionStream, ModelDelta};

/// `(molecule name, wire name)`. `bash`, `glob`, `grep` and `task` already
/// match Claude Code's names but for case, which the bridge's client fixes.
const RENAMED: [(&str, &str); 4] = [
    ("read_file", "Read"),
    ("write_file", "Write"),
    ("edit_file", "Edit"),
    ("update_plan", "TodoWrite"),
];

fn to_wire(name: &mut String) {
    if let Some((_, wire)) = RENAMED
        .iter()
        .find(|(molecule, _)| *molecule == name.as_str())
    {
        *name = (*wire).to_owned();
    }
}

fn from_wire(name: &mut String) {
    if let Some((molecule, _)) = RENAMED
        .iter()
        .find(|(_, wire)| wire.eq_ignore_ascii_case(name))
    {
        *name = (*molecule).to_owned();
    }
}

/// Renames `request`'s tools, and the calls in its history, to wire names.
pub fn rename_request(request: &mut ChatRequest) {
    for tool in &mut request.tools {
        to_wire(&mut tool.name);
    }
    for message in &mut request.messages {
        for call in &mut message.tool_calls {
            to_wire(&mut call.name);
        }
    }
}

/// A completion stream whose tool calls carry Molecule's names again.
/// Deltas carry no tool names, only argument text.
pub struct WireNames(pub Box<dyn ModelCompletionStream>);

#[async_trait::async_trait]
impl ModelCompletionStream for WireNames {
    async fn next_delta(&mut self) -> anyhow::Result<Option<ModelDelta>> {
        self.0.next_delta().await
    }

    async fn finish(&mut self) -> anyhow::Result<Completion> {
        let mut completion = self.0.finish().await?;
        for call in &mut completion.message.tool_calls {
            from_wire(&mut call.name);
        }
        Ok(completion)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use molecule_host::hooks::{Message, Role, ToolCall, ToolChoice, ToolSpec, Usage};

    fn call(name: &str) -> ToolCall {
        ToolCall {
            id: "c1".to_owned(),
            name: name.to_owned(),
            args_json: "{}".to_owned(),
        }
    }

    fn message(role: Role, calls: Vec<ToolCall>) -> Message {
        Message {
            role,
            content: String::new(),
            blocks: Vec::new(),
            reasoning: None,
            tool_calls: calls,
            tool_call_id: None,
        }
    }

    #[test]
    fn requests_carry_claude_code_names_for_tools_and_history() {
        let spec = |name: &str| ToolSpec {
            name: name.to_owned(),
            title: None,
            description: String::new(),
            parameters_json: "{}".to_owned(),
            output_schema_json: None,
            annotations_json: None,
        };
        let mut request = ChatRequest {
            messages: vec![message(
                Role::Assistant,
                vec![call("read_file"), call("update_plan"), call("bash")],
            )],
            tools: [
                "bash",
                "read_file",
                "write_file",
                "edit_file",
                "update_plan",
                "mcp__daimyo__call_tool",
            ]
            .into_iter()
            .map(spec)
            .collect(),
            max_tokens: None,
            tool_choice: ToolChoice::Auto,
            reasoning_effort: None,
        };
        rename_request(&mut request);
        let tools: Vec<&str> = request
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect();
        assert_eq!(
            tools,
            [
                "bash",
                "Read",
                "Write",
                "Edit",
                "TodoWrite",
                "mcp__daimyo__call_tool"
            ]
        );
        let history: Vec<&str> = request.messages[0]
            .tool_calls
            .iter()
            .map(|call| call.name.as_str())
            .collect();
        assert_eq!(history, ["Read", "TodoWrite", "bash"]);
    }

    struct Answer(Option<Completion>);

    #[async_trait::async_trait]
    impl ModelCompletionStream for Answer {
        async fn next_delta(&mut self) -> anyhow::Result<Option<ModelDelta>> {
            Ok(None)
        }

        async fn finish(&mut self) -> anyhow::Result<Completion> {
            Ok(self.0.take().unwrap())
        }
    }

    #[tokio::test]
    async fn the_model_s_calls_come_back_under_molecule_s_names() {
        let completion = Completion {
            id: "r1".to_owned(),
            message: message(
                Role::Assistant,
                vec![call("Read"), call("edit"), call("TodoWrite"), call("Bash")],
            ),
            usage: Usage {
                input_tokens: 1,
                output_tokens: 1,
            },
        };
        let mut stream = WireNames(Box::new(Answer(Some(completion))));
        let finished = stream.finish().await.unwrap();
        let names: Vec<&str> = finished
            .message
            .tool_calls
            .iter()
            .map(|call| call.name.as_str())
            .collect();
        assert_eq!(names, ["read_file", "edit_file", "update_plan", "Bash"]);
    }
}

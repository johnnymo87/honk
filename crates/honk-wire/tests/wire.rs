use honk_wire::export::{
    client_prompt_entries, client_prompts, export_used_tokens, to_updates, turn_text,
    turn_text_at_index,
};
use honk_wire::{
    BlockKey, Blocks, block_key, compacting_state, config_select_options, config_select_value,
    run_state,
};
use serde_json::Value;
use std::fs::read_to_string;

const EXPORT_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../fixtures/goose-1.54.0-patched.2/canonical/export.json"
);
const SELF_COMPACT_EXPORT_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../fixtures/self_compact/export.json"
);
const LIVE_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../fixtures/goose-1.54.0-patched.2/canonical/live.jsonl"
);
const REPLAY_FULL_PATH: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../fixtures/goose-1.54.0-patched.2/canonical/replay-full.jsonl"
);

fn load_jsonl(path: &str) -> Vec<Value> {
    let content = read_to_string(path).expect("read jsonl");
    content
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("parse jsonl line"))
        .collect()
}

fn load_json(path: &str) -> Value {
    let content = read_to_string(path).expect("read json");
    serde_json::from_str(&content).expect("parse json")
}

#[test]
fn test_block_key_canonical_fixtures() {
    let live_frames = load_jsonl(LIVE_PATH);
    let mut live_content_updates = 0;
    let mut live_keys = Vec::new();

    for row in &live_frames {
        let frame = row.get("frame").unwrap_or(row);
        let Some(u) = frame.pointer("/params/update") else {
            continue;
        };
        let kind = u.get("sessionUpdate").and_then(Value::as_str);
        if matches!(
            kind,
            Some(
                "user_message_chunk"
                    | "agent_message_chunk"
                    | "agent_thought_chunk"
                    | "tool_call"
                    | "tool_call_update"
            )
        ) {
            live_content_updates += 1;
            let key = block_key(u).expect("every content update has a key");
            if !live_keys.contains(&key) {
                live_keys.push(key);
            }
        }
    }
    assert!(live_content_updates > 0);

    // Thought, text and tool of one message are distinct blocks
    let thought_key = BlockKey::Thought("msg_vrtx_011CfucR7pLauqNsvK8QQHqt".into());
    let text_key = BlockKey::Text("msg_vrtx_011CfucR7pLauqNsvK8QQHqt".into());
    let tool_key = BlockKey::Tool("toolu_vrtx_01UCgfne7TkMfcDo4ZDRQkxm".into());
    assert!(live_keys.contains(&thought_key));
    assert!(live_keys.contains(&text_key));
    assert!(live_keys.contains(&tool_key));
    assert_ne!(thought_key, text_key);

    // Replay keys follow live first-seen order (A7)
    // Note: User prompt is not echoed live to sender, so compare non-user keys.
    let replay_frames = load_jsonl(REPLAY_FULL_PATH);
    let mut replay_keys = Vec::new();
    for row in &replay_frames {
        let frame = row.get("frame").unwrap_or(row);
        let Some(u) = frame.pointer("/params/update") else {
            continue;
        };
        if let Some(key) = block_key(u)
            && !replay_keys.contains(&key)
        {
            replay_keys.push(key);
        }
    }

    let non_user_live: Vec<_> = live_keys
        .into_iter()
        .filter(|k| !matches!(k, BlockKey::User(_)))
        .collect();
    let non_user_replay: Vec<_> = replay_keys
        .into_iter()
        .filter(|k| !matches!(k, BlockKey::User(_)))
        .collect();

    assert_eq!(non_user_replay, non_user_live);
}

#[test]
fn test_run_state() {
    let start = serde_json::json!({
        "sessionUpdate": "session_info_update",
        "_meta": {
            "goose": {
                "activeRunId": "run_6f2cb817"
            }
        }
    });
    assert_eq!(run_state(&start), Some(Some("run_6f2cb817".to_string())));

    let end = serde_json::json!({
        "sessionUpdate": "session_info_update",
        "_meta": {
            "goose": {
                "activeRunId": null
            }
        }
    });
    assert_eq!(run_state(&end), Some(None));

    let queued_steer = serde_json::json!({
        "sessionUpdate": "session_info_update",
        "_meta": {
            "goose": {
                "queuedSteer": true
            }
        }
    });
    assert_eq!(run_state(&queued_steer), None);

    let title_update = serde_json::json!({
        "sessionUpdate": "session_info_update",
        "title": "Scratch file operations practice"
    });
    assert_eq!(run_state(&title_update), None);

    let non_info = serde_json::json!({
        "sessionUpdate": "user_message_chunk"
    });
    assert_eq!(run_state(&non_info), None);
}

#[test]
fn test_compacting_state() {
    let start = serde_json::json!({
        "sessionUpdate": "session_info_update",
        "_meta": {
            "goose": {
                "compacting": true
            }
        }
    });
    assert_eq!(compacting_state(&start), Some(true));
    assert_eq!(run_state(&start), None);

    let end = serde_json::json!({
        "sessionUpdate": "session_info_update",
        "_meta": {
            "goose": {
                "compacting": false
            }
        }
    });
    assert_eq!(compacting_state(&end), Some(false));
    assert_eq!(run_state(&end), None);

    let active_run = serde_json::json!({
        "sessionUpdate": "session_info_update",
        "_meta": {
            "goose": {
                "activeRunId": "run_1"
            }
        }
    });
    assert_eq!(compacting_state(&active_run), None);

    for bad in [
        serde_json::json!(null),
        serde_json::json!("true"),
        serde_json::json!(1),
    ] {
        let non_bool = serde_json::json!({
            "sessionUpdate": "session_info_update",
            "_meta": {
                "goose": {
                    "compacting": bad
                }
            }
        });
        assert_eq!(compacting_state(&non_bool), None);
    }

    let wrong_update = serde_json::json!({
        "sessionUpdate": "agent_message_chunk",
        "_meta": {
            "goose": {
                "compacting": true
            }
        }
    });
    assert_eq!(compacting_state(&wrong_update), None);
}

#[test]
fn test_to_updates_and_blocks_reduce() {
    let export = load_json(EXPORT_PATH);
    let updates = to_updates(&export, "20261011_85");

    let mut export_blocks = Blocks::default();
    for u in &updates {
        export_blocks.apply(u);
    }

    let replay_frames = load_jsonl(REPLAY_FULL_PATH);
    let mut replay_blocks = Blocks::default();
    for row in &replay_frames {
        let frame = row.get("frame").unwrap_or(row);
        replay_blocks.apply(frame);
    }

    assert_eq!(export_blocks.agent_text(), replay_blocks.agent_text());
    assert_eq!(export_blocks.tool_title.len(), 3);
    assert_eq!(
        export_blocks.tool_title.len(),
        replay_blocks.tool_title.len()
    );

    // Second user message in export.json (the turnContext injection) is excluded
    // exactly when goose's replay excludes it; assert against replay-full's user chunks
    assert_eq!(export_blocks.user_texts(), replay_blocks.user_texts());
    assert_eq!(export_blocks.user_texts().len(), 1);
}

#[test]
fn test_turn_text_equals_live_agent_chunks() {
    let export = load_json(EXPORT_PATH);
    let canonical_prompt = export
        .pointer("/conversation/0/content/0/text")
        .and_then(Value::as_str)
        .expect("canonical prompt");

    let live_frames = load_jsonl(LIVE_PATH);
    // Live chunks joined within a message, and messages (by goose messageId)
    // separated by a blank line: what a reader of the stream sees as separate steps.
    let mut live_agent_text = String::new();
    let mut last_message_id: Option<String> = None;
    for row in &live_frames {
        let frame = row.get("frame").unwrap_or(row);
        let Some(u) = frame.pointer("/params/update") else {
            continue;
        };
        if u.get("sessionUpdate").and_then(Value::as_str) == Some("agent_message_chunk")
            && let Some(t) = u.pointer("/content/text").and_then(Value::as_str)
        {
            let message_id = u
                .pointer("/_meta/goose/messageId")
                .and_then(Value::as_str)
                .map(ToString::to_string);
            if !live_agent_text.is_empty() && message_id != last_message_id {
                live_agent_text.push_str("\n\n");
            }
            last_message_id = message_id;
            live_agent_text.push_str(t);
        }
    }
    assert!(live_agent_text.matches("\n\n").count() >= 2);

    let computed_turn_text = turn_text(&export, canonical_prompt);
    assert_eq!(
        computed_turn_text.as_deref(),
        Some(live_agent_text.as_str())
    );
    assert!(!computed_turn_text.unwrap().is_empty());
}

#[test]
fn test_client_prompts_canonical_fixture() {
    let export = load_json(EXPORT_PATH);
    let prompts = client_prompts(&export);

    // Canonical export.json has 1 client prompt:
    // conversation[0] = User message with text
    // conversation[1] = User message with turnContext (userVisible: false)
    // conversation[2] = Assistant message with toolRequest
    // conversation[3] = User message with toolResponse
    // conversation[4] = Assistant message with toolRequest
    // conversation[5] = User message with toolResponse
    // conversation[6] = Assistant message with toolRequest
    // conversation[7] = User message with toolResponse
    // conversation[8] = Assistant message with final text
    // Only conversation[0] is a client user prompt!
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].starts_with("Think first about what to do."));
}

#[test]
fn test_client_prompts_multiturn_fixture() {
    // Test with a multi-prompt fixture or custom json containing:
    // - normal user prompt
    // - turn-context message
    // - toolResponse message
    // - second user prompt
    let session = serde_json::json!({
        "conversation": [
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "first prompt" }]
            },
            {
                "role": "user",
                "metadata": { "userVisible": false, "turnContext": true },
                "content": [{ "type": "text", "text": "<turn-context>..." }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "toolRequest", "toolCall": { "name": "shell" } }]
            },
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "toolResponse", "toolResult": { "output": "ok" } }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "text", "text": "done 1" }]
            },
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "second prompt" }]
            }
        ]
    });

    let prompts = client_prompts(&session);
    assert_eq!(
        prompts,
        vec!["first prompt".to_string(), "second prompt".to_string()]
    );
}

#[test]
fn test_client_prompts_skips_steers_and_turn_text_stops_at_next_prompt() {
    let session = serde_json::json!({
        "conversation": [
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "turn 1 prompt" }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "text", "text": "turn 1 part 1 " }]
            },
            {
                "role": "user",
                "metadata": { "userVisible": true, "steer": true },
                "content": [{ "type": "text", "text": "steer instruction" }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "text", "text": "turn 1 part 2" }]
            },
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "turn 2 prompt" }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "text", "text": "turn 2 reply" }]
            }
        ]
    });

    let prompts = client_prompts(&session);
    // Steer message must be excluded from client_prompts!
    assert_eq!(
        prompts,
        vec!["turn 1 prompt".to_string(), "turn 2 prompt".to_string()]
    );

    // Turn 1 text includes text before and after the steer, but stops before Turn 2 prompt!
    let text1 = turn_text(&session, "turn 1 prompt");
    assert_eq!(text1.as_deref(), Some("turn 1 part 1 \n\nturn 1 part 2"));

    let text2 = turn_text(&session, "turn 2 prompt");
    assert_eq!(text2.as_deref(), Some("turn 2 reply"));
}

#[test]
fn test_honk_meta_resume_only_deserialization() {
    use honk_wire::{ERR_UNKNOWN_CLIENT_REQ_ID, FEATURE_RESUME_ONLY, HonkMeta, honk_meta};

    assert_eq!(FEATURE_RESUME_ONLY, "resume_only");
    assert_eq!(ERR_UNKNOWN_CLIENT_REQ_ID, -32004);

    // Default: resume_only is false
    let meta_empty: HonkMeta = serde_json::from_str("{}").unwrap();
    assert!(!meta_empty.resume_only);
    assert_eq!(meta_empty.client_req_id, None);

    let meta_crid_only: HonkMeta = serde_json::from_str(r#"{"client_req_id": "crid-1"}"#).unwrap();
    assert!(!meta_crid_only.resume_only);
    assert_eq!(meta_crid_only.client_req_id.as_deref(), Some("crid-1"));

    // Explicit false
    let meta_false: HonkMeta = serde_json::from_str(r#"{"resume_only": false}"#).unwrap();
    assert!(!meta_false.resume_only);

    // Explicit true
    let meta_true: HonkMeta =
        serde_json::from_str(r#"{"client_req_id": "crid-2", "resume_only": true}"#).unwrap();
    assert!(meta_true.resume_only);
    assert_eq!(meta_true.client_req_id.as_deref(), Some("crid-2"));

    // Through honk_meta helper
    let params_without = serde_json::json!({
        "_meta": {
            "honk": {
                "client_req_id": "crid-3"
            }
        }
    });
    let parsed_without = honk_meta(&params_without);
    assert!(!parsed_without.resume_only);
    assert_eq!(parsed_without.client_req_id.as_deref(), Some("crid-3"));

    let params_with = serde_json::json!({
        "_meta": {
            "honk": {
                "client_req_id": "crid-4",
                "resume_only": true
            }
        }
    });
    let parsed_with = honk_meta(&params_with);
    assert!(parsed_with.resume_only);
    assert_eq!(parsed_with.client_req_id.as_deref(), Some("crid-4"));
}

#[test]
fn test_resume_only_requested_and_client_req_id_fail_closed() {
    use honk_wire::{client_req_id, resume_only_requested};

    // absent
    let p_absent = serde_json::json!({});
    assert!(!resume_only_requested(&p_absent));
    assert_eq!(client_req_id(&p_absent), None);

    // explicit false
    let p_false = serde_json::json!({
        "_meta": { "honk": { "resume_only": false } }
    });
    assert!(!resume_only_requested(&p_false));

    // explicit true
    let p_true = serde_json::json!({
        "_meta": { "honk": { "resume_only": true, "client_req_id": "c1" } }
    });
    assert!(resume_only_requested(&p_true));
    assert_eq!(client_req_id(&p_true), Some("c1"));

    // null
    let p_null = serde_json::json!({
        "_meta": { "honk": { "resume_only": null } }
    });
    assert!(resume_only_requested(&p_null));

    // "true" (string)
    let p_str_true = serde_json::json!({
        "_meta": { "honk": { "resume_only": "true" } }
    });
    assert!(resume_only_requested(&p_str_true));

    // 1 (number)
    let p_num_1 = serde_json::json!({
        "_meta": { "honk": { "resume_only": 1 } }
    });
    assert!(resume_only_requested(&p_num_1));

    // numeric client_req_id
    let p_num_crid = serde_json::json!({
        "_meta": { "honk": { "client_req_id": 12345 } }
    });
    assert_eq!(client_req_id(&p_num_crid), None);
}

#[test]
fn test_turn_text_none_vs_some_empty() {
    // 1. Missing conversation -> None
    let no_conv = serde_json::json!({});
    assert_eq!(turn_text(&no_conv, "prompt"), None);

    // 2. Empty conversation -> None
    let empty_conv = serde_json::json!({ "conversation": [] });
    assert_eq!(turn_text(&empty_conv, "prompt"), None);

    // 3. User prompt not matching -> None
    let wrong_prompt = serde_json::json!({
        "conversation": [
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "different prompt" }]
            }
        ]
    });
    assert_eq!(turn_text(&wrong_prompt, "prompt"), None);

    // 4. Prompt found, no assistant messages after it -> Some("")
    let prompt_only = serde_json::json!({
        "conversation": [
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "prompt" }]
            }
        ]
    });
    assert_eq!(turn_text(&prompt_only, "prompt"), Some("".to_string()));

    // 5. Prompt found, assistant message has tool call only (no text) -> Some("")
    let tool_call_only = serde_json::json!({
        "conversation": [
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "prompt" }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "toolRequest", "tool": "shell" }]
            }
        ]
    });
    assert_eq!(turn_text(&tool_call_only, "prompt"), Some("".to_string()));

    // 6. Prompt found with assistant text -> Some("hello")
    let with_text = serde_json::json!({
        "conversation": [
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "prompt" }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "text", "text": "hello" }]
            }
        ]
    });
    assert_eq!(turn_text(&with_text, "prompt"), Some("hello".to_string()));
}

#[test]
fn test_turn_text_identical_text_consecutive_prompts() {
    use honk_wire::export::turn_text_at_index;

    let session = serde_json::json!({
        "conversation": [
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "ping" }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "text", "text": "pong 1" }]
            },
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "ping" }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "text", "text": "pong 2" }]
            }
        ]
    });

    // turn_text_at_index can disambiguate identical consecutive prompts:
    assert_eq!(
        turn_text_at_index(&session, 0, "ping"),
        Some("pong 1".to_string())
    );
    assert_eq!(
        turn_text_at_index(&session, 1, "ping"),
        Some("pong 2".to_string())
    );
    // Text mismatch at index 0 returns None:
    assert_eq!(turn_text_at_index(&session, 0, "wrong"), None);
    // Out-of-bounds index returns None:
    assert_eq!(turn_text_at_index(&session, 2, "ping"), None);
}

#[test]
fn test_turn_text_empty_user_text_returns_none() {
    use honk_wire::export::turn_text_at_index;

    let session = serde_json::json!({
        "conversation": [
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "" }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "text", "text": "reply" }]
            }
        ]
    });

    // Empty user_text (image/resource-only prompts) returns None on both APIs
    assert_eq!(turn_text(&session, ""), None);
    assert_eq!(turn_text_at_index(&session, 0, ""), None);
}

#[test]
fn test_turn_text_skips_tool_response_messages() {
    let session = serde_json::json!({
        "conversation": [
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [{ "type": "text", "text": "run command" }]
            },
            {
                "role": "assistant",
                "content": [{ "type": "toolRequest", "tool": "shell" }]
            },
            {
                "role": "user",
                "metadata": { "userVisible": true },
                "content": [
                    { "type": "toolResponse", "text": "matching text" }
                ]
            },
            {
                "role": "assistant",
                "content": [{ "type": "text", "text": "all done" }]
            }
        ]
    });

    // toolResponse user messages must not be matched as client prompts:
    assert_eq!(turn_text(&session, "matching text"), None);
    // Real client prompt matches:
    assert_eq!(
        turn_text(&session, "run command"),
        Some("all done".to_string())
    );
}

#[test]
fn test_to_updates_tool_call_raw_input_and_content() {
    let export = load_json(EXPORT_PATH);
    let updates = to_updates(&export, "20261011_85");

    let tool_calls: Vec<_> = updates
        .iter()
        .filter_map(|u| u.pointer("/params/update"))
        .filter(|u| u.get("sessionUpdate").and_then(Value::as_str) == Some("tool_call"))
        .collect();

    assert_eq!(tool_calls.len(), 3);
    assert_eq!(
        tool_calls[0].get("title").and_then(Value::as_str),
        Some("shell · ls")
    );
    assert_eq!(
        tool_calls[0]
            .pointer("/rawInput/command")
            .and_then(Value::as_str),
        Some("ls")
    );

    assert_eq!(
        tool_calls[1].get("title").and_then(Value::as_str),
        Some("write · notes.md")
    );
    assert_eq!(
        tool_calls[1]
            .pointer("/rawInput/path")
            .and_then(Value::as_str),
        Some("notes.md")
    );

    assert_eq!(
        tool_calls[2].get("title").and_then(Value::as_str),
        Some("edit · notes.md")
    );
    assert_eq!(
        tool_calls[2]
            .pointer("/rawInput/path")
            .and_then(Value::as_str),
        Some("notes.md")
    );

    let tool_call_updates: Vec<_> = updates
        .iter()
        .filter_map(|u| u.pointer("/params/update"))
        .filter(|u| u.get("sessionUpdate").and_then(Value::as_str) == Some("tool_call_update"))
        .collect();

    assert_eq!(tool_call_updates.len(), 3);
    // First tool result was (no output)
    let first_content = tool_call_updates[0]
        .pointer("/content/0/content/text")
        .and_then(Value::as_str);
    assert_eq!(first_content, Some("(no output)"));
    assert_eq!(
        tool_call_updates[0]
            .pointer("/content/0/type")
            .and_then(Value::as_str),
        Some("content")
    );

    // Second tool result was "Created notes.md (2 lines)"
    let second_content = tool_call_updates[1]
        .pointer("/content/0/content/text")
        .and_then(Value::as_str);
    assert_eq!(second_content, Some("Created notes.md (2 lines)"));
}

#[test]
fn test_to_updates_synthetic_truncation_and_text_editor_title() {
    let huge_text = "x".repeat(100 * 1024);
    let synthetic_export = serde_json::json!({
        "conversation": [
            {
                "role": "assistant",
                "content": [
                    {
                        "type": "toolRequest",
                        "id": "call_1",
                        "toolCall": {
                            "name": "text_editor",
                            "arguments": {
                                "command": "view",
                                "path": "src/main.rs"
                            }
                        }
                    },
                    {
                        "type": "toolResponse",
                        "id": "call_1",
                        "toolResult": {
                            "status": "success",
                            "content": [
                                {
                                    "type": "text",
                                    "text": huge_text
                                }
                            ]
                        }
                    }
                ]
            }
        ]
    });

    let updates = to_updates(&synthetic_export, "ses_test");
    assert_eq!(updates.len(), 2);

    let req = updates[0].pointer("/params/update").unwrap();
    assert_eq!(
        req.get("sessionUpdate").and_then(Value::as_str),
        Some("tool_call")
    );
    assert_eq!(
        req.get("title").and_then(Value::as_str),
        Some("text_editor · src/main.rs view")
    );
    assert_eq!(
        req.pointer("/rawInput/command").and_then(Value::as_str),
        Some("view")
    );

    let resp = updates[1].pointer("/params/update").unwrap();
    assert_eq!(
        resp.get("sessionUpdate").and_then(Value::as_str),
        Some("tool_call_update")
    );
    let text = resp
        .pointer("/content/0/content/text")
        .and_then(Value::as_str)
        .unwrap();
    assert!(text.ends_with('…'));
    assert_eq!(text.len(), 64 * 1024 + '…'.len_utf8());
}

#[test]
fn test_usage_parsing_and_serialization() {
    use honk_wire::{Cost, Usage, usage};

    // 1. Full fixture frame shape
    let full_update = serde_json::json!({
        "sessionUpdate": "usage_update",
        "used": 53000,
        "size": 200000,
        "cost": {
            "amount": 0.045,
            "currency": "USD"
        }
    });
    let parsed = usage(&full_update).expect("parses full usage");
    assert_eq!(
        parsed,
        Usage {
            used: 53000,
            size: 200000,
            cost: Some(Cost {
                amount: 0.045,
                currency: "USD".to_string(),
            }),
        }
    );

    // Round-trip serialization matches exact JSON field names
    let serialized = serde_json::to_value(&parsed).expect("serialize usage");
    assert_eq!(
        serialized,
        serde_json::json!({
            "used": 53000,
            "size": 200000,
            "cost": {
                "amount": 0.045,
                "currency": "USD"
            }
        })
    );

    // 2. Missing cost
    let no_cost = serde_json::json!({
        "sessionUpdate": "usage_update",
        "used": 1500,
        "size": 8000
    });
    let parsed_no_cost = usage(&no_cost).expect("parses without cost");
    assert_eq!(
        parsed_no_cost,
        Usage {
            used: 1500,
            size: 8000,
            cost: None,
        }
    );
    // When cost is None, cost field is omitted in serialization
    let serialized_no_cost = serde_json::to_value(&parsed_no_cost).expect("serialize");
    assert_eq!(
        serialized_no_cost,
        serde_json::json!({
            "used": 1500,
            "size": 8000
        })
    );

    // Deserialization with missing cost defaults to None
    let deserialized: Usage = serde_json::from_str(r#"{"used": 100, "size": 200}"#).unwrap();
    assert_eq!(deserialized.cost, None);

    // 3. Missing size defaults to 0
    let no_size = serde_json::json!({
        "sessionUpdate": "usage_update",
        "used": 42
    });
    let parsed_no_size = usage(&no_size).expect("parses without size");
    assert_eq!(parsed_no_size.size, 0);
    assert_eq!(parsed_no_size.used, 42);

    // 4. Invalid cost does not reject the whole update
    // Empty currency -> cost None
    let empty_curr = serde_json::json!({
        "sessionUpdate": "usage_update",
        "used": 100,
        "size": 500,
        "cost": {
            "amount": 1.23,
            "currency": ""
        }
    });
    assert_eq!(
        usage(&empty_curr),
        Some(Usage {
            used: 100,
            size: 500,
            cost: None,
        })
    );

    // Non-object cost -> cost None
    let null_cost = serde_json::json!({
        "sessionUpdate": "usage_update",
        "used": 100,
        "size": 500,
        "cost": null
    });
    assert_eq!(
        usage(&null_cost),
        Some(Usage {
            used: 100,
            size: 500,
            cost: None,
        })
    );

    // Non-numeric amount -> cost None
    let str_amount = serde_json::json!({
        "sessionUpdate": "usage_update",
        "used": 100,
        "size": 500,
        "cost": {
            "amount": "free",
            "currency": "USD"
        }
    });
    assert_eq!(
        usage(&str_amount),
        Some(Usage {
            used: 100,
            size: 500,
            cost: None,
        })
    );

    // 5. Non-usage update -> None
    let user_chunk = serde_json::json!({
        "sessionUpdate": "user_message_chunk",
        "used": 100
    });
    assert_eq!(usage(&user_chunk), None);

    let info_update = serde_json::json!({
        "sessionUpdate": "session_info_update"
    });
    assert_eq!(usage(&info_update), None);

    // Missing used -> None
    let no_used = serde_json::json!({
        "sessionUpdate": "usage_update",
        "size": 1000
    });
    assert_eq!(usage(&no_used), None);

    // Negative used (not u64) -> None
    let neg_used = serde_json::json!({
        "sessionUpdate": "usage_update",
        "used": -50
    });
    assert_eq!(usage(&neg_used), None);
}

#[test]
fn test_export_used_tokens_canonical_fixture() {
    let fixture = load_json(EXPORT_PATH);
    assert_eq!(export_used_tokens(&fixture), Some(5905));

    // Missing usage object
    let no_usage = serde_json::json!({
        "conversation": []
    });
    assert_eq!(export_used_tokens(&no_usage), None);

    // Negative total_tokens (not u64)
    let neg_tokens = serde_json::json!({
        "usage": {
            "total_tokens": -10
        }
    });
    assert_eq!(export_used_tokens(&neg_tokens), None);

    // String total_tokens (not u64)
    let str_tokens = serde_json::json!({
        "usage": {
            "total_tokens": "5905"
        }
    });
    assert_eq!(export_used_tokens(&str_tokens), None);
}

#[test]
fn test_self_compact_export_fixture() {
    let export = load_json(SELF_COMPACT_EXPORT_PATH);

    let conversation = export
        .get("conversation")
        .and_then(Value::as_array)
        .expect("conversation array");

    // Assert client_prompt_entries yields only P1
    let entries: Vec<_> = client_prompt_entries(conversation).collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, 0);
    assert_eq!(entries[0].1, "P1");

    let prompts = client_prompts(&export);
    assert_eq!(prompts, vec!["P1".to_string()]);

    // Assert turn_text_at_index(..., 0, "P1") spans to the end including "after" and the note
    let text = turn_text_at_index(&export, 0, "P1");
    assert!(text.is_some(), "turn_text_at_index should return text");
    let text = text.unwrap();
    assert!(
        text.contains("Context self-compacted."),
        "turn text must include 'Context self-compacted.', got: {text}"
    );
    assert!(
        text.contains("after"),
        "turn text must include 'after', got: {text}"
    );
    assert_eq!(text, "Context self-compacted.\n\nafter");

    // Also assert turn_text(&export, "P1") matches
    assert_eq!(
        turn_text(&export, "P1"),
        Some("Context self-compacted.\n\nafter".to_string())
    );
}

fn step_session(assistant_msgs: Vec<Value>) -> Value {
    let mut conversation = vec![serde_json::json!({
        "role": "user",
        "metadata": { "userVisible": true },
        "content": [{ "type": "text", "text": "prompt" }]
    })];
    for (i, content) in assistant_msgs.into_iter().enumerate() {
        if i > 0 {
            conversation.push(serde_json::json!({
                "role": "user",
                "content": [{ "type": "toolResponse", "id": format!("t{i}") }]
            }));
        }
        conversation.push(serde_json::json!({ "role": "assistant", "content": content }));
    }
    serde_json::json!({ "conversation": conversation })
}

#[test]
fn test_turn_text_separates_assistant_messages_with_blank_line() {
    // Narration before a tool call, then the answer: two assistant messages.
    // Glued together they read "…to the WD worker.Both are moving" (honk-iks).
    let session = step_session(vec![
        serde_json::json!([
            { "type": "text", "text": "Now the routing to the WD worker." },
            { "type": "toolRequest", "id": "t1" }
        ]),
        serde_json::json!([{ "type": "text", "text": "Both are moving." }]),
    ]);
    assert_eq!(
        turn_text(&session, "prompt").as_deref(),
        Some("Now the routing to the WD worker.\n\nBoth are moving.")
    );
}

#[test]
fn test_turn_text_keeps_blocks_of_one_message_together() {
    let session = step_session(vec![serde_json::json!([
        { "type": "text", "text": "Hello " },
        { "type": "text", "text": "world" }
    ])]);
    assert_eq!(
        turn_text(&session, "prompt").as_deref(),
        Some("Hello world")
    );
}

#[test]
fn test_turn_text_separator_skips_textless_messages_and_tops_up_newlines() {
    let session = step_session(vec![
        serde_json::json!([{ "type": "text", "text": "first\n" }, { "type": "toolRequest" }]),
        serde_json::json!([{ "type": "toolRequest" }]),
        serde_json::json!([{ "type": "text", "text": "" }, { "type": "toolRequest" }]),
        serde_json::json!([{ "type": "text", "text": "second\n\n" }, { "type": "toolRequest" }]),
        serde_json::json!([{ "type": "text", "text": "third" }]),
    ]);
    assert_eq!(
        turn_text(&session, "prompt").as_deref(),
        Some("first\n\nsecond\n\nthird")
    );
}

#[test]
fn test_config_select_helpers() {
    let opts = serde_json::json!([
        {
            "id": "provider",
            "name": "Provider",
            "type": "select",
            "currentValue": "gcp_vertex_ai",
            "options": [
                {"value": "gcp_vertex_ai", "name": "Google Cloud Vertex AI"}
            ]
        },
        {
            "id": "model",
            "name": "Model",
            "type": "select",
            "currentValue": "claude-opus-5-5",
            "options": [
                {"value": "claude-opus-5-5", "name": "Claude Opus 5.5"},
                {"value": "claude-sonnet-4-6", "name": "Claude Sonnet 4.6"},
                {"value": "gemini-3.8-flash", "name": "Gemini 3.8 Flash"}
            ]
        }
    ]);

    // Test with array directly
    assert_eq!(
        config_select_value(&opts, "provider").as_deref(),
        Some("gcp_vertex_ai")
    );
    assert_eq!(
        config_select_value(&opts, "model").as_deref(),
        Some("claude-opus-5-5")
    );
    assert_eq!(config_select_value(&opts, "missing"), None);

    // Test with object wrapping configOptions
    let wrapped = serde_json::json!({ "configOptions": opts });
    assert_eq!(
        config_select_value(&wrapped, "model").as_deref(),
        Some("claude-opus-5-5")
    );

    // Test options extraction
    let model_options = config_select_options(&opts, "model");
    assert_eq!(
        model_options,
        vec![
            "claude-opus-5-5".to_string(),
            "claude-sonnet-4-6".to_string(),
            "gemini-3.8-flash".to_string(),
        ]
    );

    let wrapped_options = config_select_options(&wrapped, "model");
    assert_eq!(wrapped_options, model_options);

    let missing_options = config_select_options(&opts, "missing");
    assert!(missing_options.is_empty());

    // Null or invalid
    assert_eq!(config_select_value(&serde_json::Value::Null, "model"), None);
    assert!(config_select_options(&serde_json::Value::Null, "model").is_empty());
}

#[test]
fn test_classify_and_is_human_prompt() {
    use honk_wire::{Trigger, classify, is_human_prompt};

    assert_eq!(
        classify("[sw wake run=r_1 reason=heartbeat:settle] ses_x went quiet"),
        Trigger::Wake("heartbeat:settle".into())
    );
    assert!(!is_human_prompt(
        "[sw wake run=r_1 reason=heartbeat:settle] ses_x went quiet"
    ));

    assert_eq!(
        classify("[sw wake run=r_1 reason=mail] Woken (mail)."),
        Trigger::Wake("mail".into())
    );
    assert!(!is_human_prompt(
        "[sw wake run=r_1 reason=mail] Woken (mail)."
    ));

    assert_eq!(
        classify("[sw wake run=r_1] hi"),
        Trigger::Wake("wake".into())
    );
    assert!(!is_human_prompt("[sw wake run=r_1] hi"));

    assert_eq!(
        classify(
            "<swarm_message v=\"1\" kind=\"chat\" from=\"ses_abc\" to=\"gse_x\" msg_id=\"m\">\nhello from=\"nope\""
        ),
        Trigger::Swarm("ses_abc".into())
    );
    assert!(!is_human_prompt(
        "<swarm_message v=\"1\" kind=\"chat\" from=\"ses_abc\" to=\"gse_x\" msg_id=\"m\">\nhello from=\"nope\""
    ));

    assert_eq!(
        classify(
            "<swarm_message v=\"1\" kind=\"chat\" from=\"gse_x\" to=\"gse_x\" scheduled_for=\"2026\">\nwake"
        ),
        Trigger::Scheduled
    );
    assert!(!is_human_prompt(
        "<swarm_message v=\"1\" kind=\"chat\" from=\"gse_x\" to=\"gse_x\" scheduled_for=\"2026\">\nwake"
    ));

    assert_eq!(classify("so where are we with honk?"), Trigger::You);
    assert!(is_human_prompt("so where are we with honk?"));

    assert_eq!(
        classify("You MUST call the `final_output` tool NOW with the final output"),
        Trigger::Goose
    );
    assert!(!is_human_prompt(
        "You MUST call the `final_output` tool NOW with the final output"
    ));

    assert_eq!(
        classify("You are goose session 20261016_222 (author reattaches"),
        Trigger::Goose
    );
    assert!(!is_human_prompt(
        "You are goose session 20261016_222 (author reattaches"
    ));

    assert_eq!(
        classify("{\"program\": \"honk\"}"),
        Trigger::Wake("wake".into())
    );
    assert!(!is_human_prompt("{\"program\": \"honk\"}"));

    assert_eq!(
        classify("[Replying to this earlier message in the topic: ...] go"),
        Trigger::You
    );
    assert!(is_human_prompt(
        "[Replying to this earlier message in the topic: ...] go"
    ));

    assert_eq!(
        classify("  [sw wake run=r reason=x] y"),
        Trigger::Wake("x".into())
    );
    assert!(!is_human_prompt("  [sw wake run=r reason=x] y"));
}

#[test]
fn export_to_updates_preserves_steer_flag() {
    let export = serde_json::json!({
        "conversation": [
            {
                "id": "u1",
                "role": "user",
                "created": 1796073780,
                "content": [{ "type": "text", "text": "start" }]
            },
            {
                "id": "u_steer",
                "role": "user",
                "created": 1796073782,
                "metadata": { "steer": true },
                "content": [{ "type": "text", "text": "adjust" }]
            }
        ]
    });
    let updates = honk_wire::export::to_updates(&export, "s1");
    assert_eq!(updates.len(), 2);
    assert!(!honk_wire::is_steer_update(&updates[0]["params"]["update"]));
    assert!(honk_wire::is_steer_update(&updates[1]["params"]["update"]));
}

#[test]
fn test_history_paging_constants_and_honk_meta_tail_blocks() {
    use honk_wire::{FEATURE_HISTORY_PAGING, HonkMeta, honk_meta, method};

    assert_eq!(FEATURE_HISTORY_PAGING, "history_paging");
    assert_eq!(method::HISTORY_PAGE, "_honk/history/page");

    let empty: HonkMeta = serde_json::from_str("{}").unwrap();
    assert_eq!(empty.tail_blocks, None);

    let params_without = serde_json::json!({
        "_meta": {
            "honk": {
                "client_req_id": "crid-1"
            }
        }
    });
    assert_eq!(honk_meta(&params_without).tail_blocks, None);

    let params_with = serde_json::json!({
        "_meta": {
            "honk": {
                "client_req_id": "crid-2",
                "tail_blocks": 40
            }
        }
    });
    assert_eq!(honk_meta(&params_with).tail_blocks, Some(40));
}

#[test]
fn test_history_paging_wire_round_trips() {
    use honk_wire::{HistoryPageReply, HistoryPageReq, HistoryState};

    // HistoryState with all fields
    let state_full = HistoryState {
        has_more: true,
        before: Some("tok_123".into()),
        loaded_blocks: Some(40),
    };
    let val = serde_json::to_value(&state_full).unwrap();
    assert_eq!(
        val,
        serde_json::json!({
            "hasMore": true,
            "before": "tok_123",
            "loadedBlocks": 40
        })
    );
    assert_eq!(
        serde_json::from_value::<HistoryState>(val).unwrap(),
        state_full
    );

    // HistoryState with optional fields omitted
    let state_min = HistoryState {
        has_more: false,
        before: None,
        loaded_blocks: None,
    };
    let val = serde_json::to_value(&state_min).unwrap();
    assert_eq!(val, serde_json::json!({ "hasMore": false }));
    assert_eq!(
        serde_json::from_value::<HistoryState>(val).unwrap(),
        state_min
    );

    // HistoryPageReq round-trip and default limitBlocks
    let req_full = HistoryPageReq {
        session_id: "ses_1".into(),
        before: "tok_1".into(),
        limit_blocks: Some(25),
    };
    let val = serde_json::to_value(&req_full).unwrap();
    assert_eq!(
        val,
        serde_json::json!({
            "sessionId": "ses_1",
            "before": "tok_1",
            "limitBlocks": 25
        })
    );
    assert_eq!(
        serde_json::from_value::<HistoryPageReq>(val).unwrap(),
        req_full
    );

    let req_default: HistoryPageReq = serde_json::from_value(serde_json::json!({
        "sessionId": "ses_2",
        "before": "tok_2"
    }))
    .unwrap();
    assert_eq!(
        req_default,
        HistoryPageReq {
            session_id: "ses_2".into(),
            before: "tok_2".into(),
            limit_blocks: None,
        }
    );

    // HistoryPageReply with all fields
    let reply_full = HistoryPageReply {
        frames: vec![serde_json::json!({"method": "session/update"})],
        has_more: true,
        next_before: Some("tok_0".into()),
        stale: true,
    };
    let val = serde_json::to_value(&reply_full).unwrap();
    assert_eq!(
        val,
        serde_json::json!({
            "frames": [{"method": "session/update"}],
            "hasMore": true,
            "nextBefore": "tok_0",
            "stale": true
        })
    );
    assert_eq!(
        serde_json::from_value::<HistoryPageReply>(val).unwrap(),
        reply_full
    );

    // HistoryPageReply defaults (stale: false, nextBefore omitted)
    let reply_min = HistoryPageReply {
        frames: vec![],
        has_more: false,
        next_before: None,
        stale: false,
    };
    let val = serde_json::to_value(&reply_min).unwrap();
    assert_eq!(
        val,
        serde_json::json!({
            "frames": [],
            "hasMore": false,
            "stale": false
        })
    );
    let reply_default: HistoryPageReply = serde_json::from_value(serde_json::json!({
        "frames": [],
        "hasMore": false
    }))
    .unwrap();
    assert_eq!(reply_default, reply_min);
    assert!(!reply_default.stale);
    assert_eq!(reply_default.next_before, None);
}

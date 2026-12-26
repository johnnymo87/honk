use honk::chat::{
    ChatCore, ChatOpts, Effect, IdAlloc, Input, Notice, NoticeKind, Ownership, RunState,
};
use honk_wire::Cursor;
use serde_json::json;
use std::time::{Duration, Instant};

fn new_test_core() -> (ChatCore, Instant) {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 0x1234,
        idle_timeout: Some(Duration::from_secs(30 * 60)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    // Complete initial replay phase
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": {
            "sessionId": "test-session",
            "epoch": 1,
            "seq": 0
        }
    })));
    (core, now)
}

fn find_notice<'a>(effects: &'a [Effect], sub: &str) -> Option<&'a Notice> {
    effects.iter().find_map(|e| match e {
        Effect::Notice(n) if n.text.contains(sub) => Some(n),
        _ => None,
    })
}

fn has_notice(effects: &[Effect], sub: &str) -> bool {
    find_notice(effects, sub).is_some()
}

#[test]
fn test_ownership_echo_before_run_start_sets_own() {
    let (mut core, _) = new_test_core();
    // 1. Send prompt -> crid is honk-chat-0000000000001234-1
    core.handle(Input::Line("my prompt".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    // 2. Real wire order: user_message_chunk echo arrives BEFORE activeRunId!
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "synth_1",
                "content": { "type": "text", "text": "my prompt" },
                "_meta": {
                    "honk": {
                        "source": { "client_req_id": crid }
                    }
                }
            }
        }
    })));

    // 3. session_info_update arrives with activeRunId
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_10" } }
            }
        }
    })));

    assert_eq!(*core.run_state(), RunState::Running("run_10".into()));
    assert_eq!(core.ownership(), Ownership::Own);
}

#[test]
fn test_ownership_foreign_echo_before_run_start_sets_foreign() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("my prompt".into()));

    // Another client's echo arrives before run start
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "foreign_synth",
                "content": { "type": "text", "text": "someone else" },
                "_meta": {
                    "honk": {
                        "source": { "client_req_id": "other-client-crid-99" }
                    }
                }
            }
        }
    })));

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_foreign_1" } }
            }
        }
    })));

    assert_eq!(*core.run_state(), RunState::Running("run_foreign_1".into()));
    assert_eq!(core.ownership(), Ownership::Foreign);
}

#[test]
fn test_ownership_no_echo_prompt_in_flight_sets_pending() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("my prompt".into()));

    // Run starts without an echo frame
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_mystery" } }
            }
        }
    })));

    assert_eq!(*core.run_state(), RunState::Running("run_mystery".into()));
    // With our prompt in flight and no echo yet, ownership is Pending!
    assert_eq!(core.ownership(), Ownership::Pending);
}

#[test]
fn test_ownership_late_echo_transitions_pending_to_own() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("my prompt".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    // Line entered while pending -> held!
    core.handle(Input::Line("held steer".into()));

    // Run starts with no echo -> Pending
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_delayed" } }
            }
        }
    })));
    assert_eq!(core.ownership(), Ownership::Pending);

    // Late echo arrives inside the run!
    let late_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "late_synth",
                "content": { "type": "text", "text": "my prompt" },
                "_meta": {
                    "honk": {
                        "source": { "client_req_id": crid }
                    }
                }
            }
        }
    })));

    // Transitions to Own and held lines are steered!
    assert_eq!(core.ownership(), Ownership::Own);
    let steer = late_effs.iter().find(|e| matches!(e, Effect::Request { method, .. } if method == "_goose/unstable/session/steer")).unwrap();
    let Effect::Request { params, .. } = steer else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "held steer");
}

#[test]
fn test_parked_behind_foreign_sequence() {
    let (mut core, _) = new_test_core();
    // 1. We send a prompt -> parked in honkd behind another client's turn
    core.handle(Input::Line("our prompt".into()));
    let our_crid = core.prompt_sent().unwrap().crid.clone();

    // 2. Foreign echo + run start arrives
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": "foreign-crid" } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "foreign_run" } }
            }
        }
    })));
    assert_eq!(core.ownership(), Ownership::Foreign);

    // 3. User types a line -> held, not steered!
    let hold_effs = core.handle(Input::Line("more work".into()));
    assert!(!hold_effs.iter().any(
        |e| matches!(e, Effect::Request { method, .. } if method == "_goose/unstable/session/steer")
    ));

    // 4. Foreign permission request arrives -> NOT answered, stored as pending
    let perm_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": "foreign-perm",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "dangerous_tool" },
            "options": [{ "optionId": "o1", "name": "o1", "kind": "allow_once" }]
        }
    })));
    assert!(
        !perm_effs
            .iter()
            .any(|e| matches!(e, Effect::Respond { .. }))
    );
    assert!(has_notice(&perm_effs, "another client's turn"));

    // 5. Ctrl-C pressed -> REFUSED with notice mentioning /cancel!
    let cancel_effs = core.handle(Input::Interrupt);
    assert!(
        !cancel_effs
            .iter()
            .any(|e| matches!(e, Effect::Notify { method, .. } if method == "session/cancel"))
    );
    assert!(has_notice(&cancel_effs, "/cancel!"));

    // 6. Foreign run ends
    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    assert_eq!(*core.run_state(), RunState::Idle);
    assert_eq!(core.ownership(), Ownership::Unknown);
    // Held line moved to queue because the run ended without becoming Own!
    assert!(has_notice(&end_effs, "held lines moved to queue"));

    // 7. Now honkd releases our parked prompt: our echo arrives, then run start!
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": our_crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "our_run" } }
            }
        }
    })));
    assert_eq!(*core.run_state(), RunState::Running("our_run".into()));
    assert_eq!(core.ownership(), Ownership::Own);
}

#[test]
fn test_replay_done_flush_reoffered_permission_unknown_not_answered() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 1,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);

    // Initial replay finishes
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 1, "seq": 10 }
    })));
    assert_eq!(core.ownership(), Ownership::Unknown);

    // honkd re-offers pending permission right after replay_done
    let reoffer = json!({
        "jsonrpc": "2.0",
        "id": "reoffered-perm-1",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "unowned_tool" },
            "options": [{ "optionId": "o1", "name": "o1", "kind": "allow_once" }]
        }
    });
    let effs = core.handle(Input::Frame(reoffer));
    // Since ownership is Unknown, must NOT auto-answer!
    assert!(!effs.iter().any(|e| matches!(e, Effect::Respond { .. })));
    assert!(has_notice(&effs, "another client's turn"));
}

#[test]
fn test_auto_approve_uses_allow_once() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    // Echo + run start -> Own
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_approve" } }
            }
        }
    })));
    assert_eq!(core.ownership(), Ownership::Own);

    // Permission request with allow_always AND allow_once
    let perm = json!({
        "jsonrpc": "2.0",
        "id": "perm-allow-test",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "shell · cargo build" },
            "options": [
                { "optionId": "opt_always", "name": "always", "kind": "allow_always" },
                { "optionId": "opt_once", "name": "once", "kind": "allow_once" },
                { "optionId": "opt_reject", "name": "reject", "kind": "reject_once" }
            ]
        }
    });

    let effs = core.handle(Input::Frame(perm));
    let resp = effs
        .iter()
        .find(|e| matches!(e, Effect::Respond { .. }))
        .unwrap();
    let Effect::Respond { result, .. } = resp else {
        panic!()
    };
    // Must choose allow_once over allow_always!
    assert_eq!(result["outcome"]["optionId"], "opt_once");
    assert!(has_notice(&effs, "auto-approved: shell · cargo build"));
}

#[test]
fn test_approve_command_answers_foreign_permission() {
    let (mut core, _) = new_test_core();
    // Foreign turn
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "foreign_run" } }
            }
        }
    })));

    // Request arrives from foreign turn
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": "perm-foreign-1",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "foreign shell" },
            "options": [
                { "optionId": "allow_1", "name": "once", "kind": "allow_once" }
            ]
        }
    })));

    // Human types /approve -> answers the oldest pending request!
    let app_effs = core.handle(Input::Line("/approve".into()));
    let resp = app_effs
        .iter()
        .find(|e| matches!(e, Effect::Respond { .. }))
        .unwrap();
    let Effect::Respond { id, result } = resp else {
        panic!()
    };
    assert_eq!(id, "perm-foreign-1");
    assert_eq!(result["outcome"]["optionId"], "allow_1");
    assert!(has_notice(&app_effs, "approved: foreign shell"));

    // /approve again when empty -> warning notice
    let app_effs2 = core.handle(Input::Line("/approve".into()));
    assert!(
        !app_effs2
            .iter()
            .any(|e| matches!(e, Effect::Respond { .. }))
    );
    assert!(has_notice(&app_effs2, "no pending permission requests"));
}

#[test]
fn test_elicitation_declined_in_own_turn() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "own_run" } }
            }
        }
    })));

    // Elicitation in Own turn
    let elicit = json!({
        "jsonrpc": "2.0",
        "id": "elicit-1",
        "method": "session/elicit_input",
        "params": { "sessionId": "test-session" }
    });
    let effs = core.handle(Input::Frame(elicit));
    let resp = effs
        .iter()
        .find(|e| matches!(e, Effect::Respond { .. }))
        .unwrap();
    let Effect::Respond { id, result } = resp else {
        panic!()
    };
    assert_eq!(id, "elicit-1");
    assert_eq!(result["action"], "decline");
    assert!(has_notice(&effs, "declined elicitation request"));
}

#[test]
fn test_elicitation_not_declined_in_foreign_turn() {
    let (mut core, _) = new_test_core();
    // Foreign turn
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "foreign_run" } }
            }
        }
    })));

    let elicit = json!({
        "jsonrpc": "2.0",
        "id": "elicit-foreign",
        "method": "session/elicit_input",
        "params": { "sessionId": "test-session" }
    });
    let effs = core.handle(Input::Frame(elicit));
    // Must NOT respond!
    assert!(!effs.iter().any(|e| matches!(e, Effect::Respond { .. })));
    assert!(has_notice(
        &effs,
        "elicitation request from another client's turn"
    ));
}

#[test]
fn test_structured_notices_returned_text() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("hello prompt".into()));

    // Lost track error -> NoticeKind::Returned
    let err = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": {
            "code": -32000,
            "message": "honkd lost track of this client_req_id"
        }
    });
    let effs = core.handle(Input::Frame(err));
    let notice = find_notice(&effs, "lost track").unwrap();
    assert_eq!(notice.kind, NoticeKind::Returned);
    assert_eq!(notice.returned_text.as_deref(), Some("hello prompt"));
}

#[test]
fn test_attach_success_emits_attached_effect() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 1,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);

    let (load_id, _, _) = core.attach_request();

    let load_reply = json!({
        "jsonrpc": "2.0",
        "id": load_id,
        "result": {
            "title": "My Goose Session",
            "_meta": { "extensionResults": [] }
        }
    });

    let effs = core.handle(Input::Frame(load_reply));
    let attached = effs
        .iter()
        .find(|e| matches!(e, Effect::Attached { .. }))
        .unwrap();
    let Effect::Attached { result } = attached else {
        panic!()
    };
    assert_eq!(result["title"], "My Goose Session");
}

#[test]
fn test_attach_failure_emits_attach_failed_effect() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 1,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);

    let (load_id, _, _) = core.attach_request();

    let load_err = json!({
        "jsonrpc": "2.0",
        "id": load_id,
        "error": {
            "code": -32000,
            "message": "unheld session requires activate"
        }
    });

    let effs = core.handle(Input::Frame(load_err));
    let failed = effs
        .iter()
        .find(|e| matches!(e, Effect::AttachFailed { .. }))
        .unwrap();
    let Effect::AttachFailed { error } = failed else {
        panic!()
    };
    assert_eq!(error["message"], "unheld session requires activate");
}

#[test]
fn test_getters_queued_len_and_prompt_in_flight() {
    let (mut core, _) = new_test_core();
    assert_eq!(core.queued_len(), 0);
    assert!(!core.prompt_in_flight());

    core.handle(Input::Line("prompt 1".into()));
    assert!(core.prompt_in_flight());
    assert_eq!(core.queued_len(), 0);

    core.handle(Input::Line("held 1".into()));
    assert_eq!(core.queued_len(), 1); // held in held_steers
}

#[test]
fn test_idle_timeout_none_disables_detach() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 1,
        idle_timeout: None,
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "_honk/replay_done", "params": {"sessionId": "test-session", "epoch": 1, "seq": 0}})));

    // 100 hours pass: never detaches!
    let effs = core.handle(Input::Tick(now + Duration::from_secs(100 * 3600)));
    assert!(!core.is_detached());
    assert!(!effs.iter().any(|e| matches!(e, Effect::Detach)));
}

#[test]
fn test_id_alloc_pre_session_constructor() {
    let mut ids = IdAlloc::new();
    let new_session_req_id = ids.allocate();
    assert_eq!(new_session_req_id, 1);

    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 42,
        idle_timeout: None,
        max_turns: None,
    };
    // Pass pre-session allocator to ChatCore::with_ids
    let mut core = ChatCore::with_ids("new-session-id".into(), opts, now, ids);

    let (load_id, method, _) = core.attach_request();
    assert_eq!(load_id, 2); // Monotonic, never collides!
    assert_eq!(method, "session/load");
}

#[test]
fn test_line_idle_unknown_sends_prompt() {
    let (mut core, _) = new_test_core();
    assert_eq!(*core.run_state(), RunState::Unknown);

    let effects = core.handle(Input::Line("hello world".into()));
    let req_effect = effects
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("must emit session/prompt request");

    let Effect::Request { id, method, params } = req_effect else {
        panic!()
    };
    assert_eq!(method, "session/prompt");
    assert_eq!(*id, 1);
    assert_eq!(params["prompt"][0]["text"], "hello world");
    assert_eq!(
        params["_meta"]["honk"]["client_req_id"],
        "honk-chat-0000000000001234-1"
    );
    assert!(core.prompt_sent().is_some());
}

#[test]
fn test_line_held_when_prompt_sent_steered_on_run_start() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("initial prompt".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    // Line while prompt sent but run not started -> held!
    let effs = core.handle(Input::Line("steer while pending".into()));
    assert!(has_notice(&effs, "line held for steer"));

    // Echo + activeRunId arrives
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    let start_effects = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_42" } }
            }
        }
    })));

    assert_eq!(core.ownership(), Ownership::Own);
    let steer_req = start_effects
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_goose/unstable/session/steer"))
        .expect("must emit steer request for held line");

    let Effect::Request { id, method, params } = steer_req else {
        panic!()
    };
    assert_eq!(method, "_goose/unstable/session/steer");
    assert_eq!(*id, 2);
    assert_eq!(params["expectedRunId"], "run_42");
    assert_eq!(params["prompt"][0]["text"], "steer while pending");
}

#[test]
fn test_line_when_own_run_active_steers() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_99" } }
            }
        }
    })));

    let effects = core.handle(Input::Line("steer into active own run".into()));
    let steer_req = effects
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_goose/unstable/session/steer"))
        .expect("must emit steer request");

    let Effect::Request { id, method, params } = steer_req else {
        panic!()
    };
    assert_eq!(method, "_goose/unstable/session/steer");
    assert_eq!(*id, 2);
    assert_eq!(params["expectedRunId"], "run_99");
    assert_eq!(params["prompt"][0]["text"], "steer into active own run");
}

#[test]
fn test_line_when_foreign_run_active_queues_and_prompts_after_run_end() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "foreign_run" } }
            }
        }
    })));
    assert_eq!(core.ownership(), Ownership::Foreign);

    let eff1 = core.handle(Input::Line("message 1".into()));
    assert!(has_notice(&eff1, "turn belongs to another client"));
    assert_eq!(core.local_queue().len(), 1);

    core.handle(Input::Line("message 2".into()));
    assert_eq!(core.local_queue().len(), 2);

    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));

    let req1 = end_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("must emit session/prompt for message 1");

    let Effect::Request { id, params, .. } = req1 else {
        panic!()
    };
    assert_eq!(*id, 1);
    assert_eq!(params["prompt"][0]["text"], "message 1");
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "message 2");

    let prompt1_reply = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": { "stopReason": "end_turn" }
    });
    let reply_effs = core.handle(Input::Frame(prompt1_reply));

    let req2 = reply_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("must emit session/prompt for message 2");

    let Effect::Request { id, params, .. } = req2 else {
        panic!()
    };
    assert_eq!(*id, 2);
    assert_eq!(params["prompt"][0]["text"], "message 2");
    assert_eq!(core.local_queue().len(), 0);
}

#[test]
fn test_drop_command_clears_queue() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "foreign_run" } }
            }
        }
    })));

    core.handle(Input::Line("msg 1".into()));
    core.handle(Input::Line("msg 2".into()));
    assert_eq!(core.local_queue().len(), 2);

    let drop_effs = core.handle(Input::Line("/drop".into()));
    assert_eq!(core.local_queue().len(), 0);
    assert!(has_notice(&drop_effs, "dropped 2 queued message(s)"));
}

#[test]
fn test_prompt_reply_busy_error_marks_foreign_and_queues() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt while busy".into()));
    assert!(core.prompt_sent().is_some());

    let busy_reply = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": {
            "code": -32602,
            "message": "Invalid params",
            "data": "session already has active run `run_foreign_busy`; use _goose/unstable/session/steer"
        }
    });
    let effs = core.handle(Input::Frame(busy_reply));

    assert!(core.prompt_sent().is_none());
    assert_eq!(
        *core.run_state(),
        RunState::Running("run_foreign_busy".into())
    );
    assert_eq!(core.ownership(), Ownership::Foreign);
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "prompt while busy");
    assert!(has_notice(&effs, "turn belongs to another client"));

    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));

    let prompt_req = end_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("must re-prompt when run ended");
    let Effect::Request { id, params, .. } = prompt_req else {
        panic!()
    };
    assert_eq!(*id, 2);
    assert_eq!(
        params["_meta"]["honk"]["client_req_id"],
        "honk-chat-0000000000001234-2"
    );
    assert_eq!(params["prompt"][0]["text"], "prompt while busy");
}

#[test]
fn test_steer_error_no_active_run_converts_once_to_prompt() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt 1".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    let steer_effs = core.handle(Input::Line("steer msg".into()));
    let steer_id = steer_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_goose/unstable/session/steer" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    let steer_reply = json!({
        "jsonrpc": "2.0",
        "id": steer_id,
        "error": {
            "code": -32602,
            "message": "Invalid params",
            "data": "no active run to steer"
        }
    });

    let convert_effs = core.handle(Input::Frame(steer_reply));
    let prompt_req = convert_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("must convert steer to prompt");
    let Effect::Request { params, .. } = prompt_req else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "steer msg");
    assert!(has_notice(&convert_effs, "converting to prompt"));
}

#[test]
fn test_steer_error_mismatch_prints_text_back() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt 1".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    let steer_effs = core.handle(Input::Line("steer mismatch".into()));
    let steer_id = steer_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_goose/unstable/session/steer" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    let mismatch_reply = json!({
        "jsonrpc": "2.0",
        "id": steer_id,
        "error": {
            "code": -32602,
            "message": "Invalid params",
            "data": {
                "message": "expected active run id `run_1` but found `run_2`",
                "expectedRunId": "run_1",
                "actualRunId": "run_2"
            }
        }
    });

    let reply_effs = core.handle(Input::Frame(mismatch_reply));
    assert!(
        !reply_effs
            .iter()
            .any(|e| matches!(e, Effect::Request { .. }))
    );
    let notice = find_notice(&reply_effs, "the turn you were steering ended").unwrap();
    assert_eq!(notice.kind, NoticeKind::Returned);
    assert_eq!(notice.returned_text.as_deref(), Some("steer mismatch"));
}

#[test]
fn test_at_most_one_conversion_prompt_steer() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("init".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    let effs = core.handle(Input::Line("msg".into()));
    let steer_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_goose/unstable/session/steer" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    let effs2 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": steer_id,
        "error": { "code": -32602, "data": "no active run to steer" }
    })));

    let prompt_id = effs2
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/prompt" => Some(*id),
            _ => None,
        })
        .unwrap();

    let fail_reply = json!({
        "jsonrpc": "2.0",
        "id": prompt_id,
        "error": { "code": -32602, "message": "cannot run" }
    });
    let final_effs = core.handle(Input::Frame(fail_reply));
    let notice = find_notice(&final_effs, "your message did not run").unwrap();
    assert_eq!(notice.kind, NoticeKind::Returned);
    assert_eq!(notice.returned_text.as_deref(), Some("msg"));
}

#[test]
fn test_unconsumed_steer_reported_at_run_end() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("init".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    let steer_effs = core.handle(Input::Line("steer text unconsumed".into()));
    let steer_id = steer_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_goose/unstable/session/steer" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": steer_id,
        "result": { "runId": "run_1", "messageId": "steer_msg_123" }
    })));

    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));

    let notice = find_notice(&end_effs, "steer not consumed").unwrap();
    assert_eq!(notice.kind, NoticeKind::Warning);
    assert!(notice.text.contains("steer text unconsumed"));
}

#[test]
fn test_steer_unconsumed_notification() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("init".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    let steer_effs = core.handle(Input::Line("steer text notify".into()));
    let steer_id = steer_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_goose/unstable/session/steer" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": steer_id,
        "result": { "runId": "run_1", "messageId": "steer_msg_456" }
    })));

    let notif_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/steer_unconsumed",
        "params": { "sessionId": "test-session", "messageId": "steer_msg_456" }
    })));

    let notice = find_notice(&notif_effs, "steer not consumed").unwrap();
    assert_eq!(notice.kind, NoticeKind::Warning);
    assert!(notice.text.contains("steer text notify"));

    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    assert!(!has_notice(&end_effs, "steer not consumed"));
}

#[test]
fn test_steer_consumed_via_user_message_chunk() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("init".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    let steer_effs = core.handle(Input::Line("steer text consumed".into()));
    let steer_id = steer_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_goose/unstable/session/steer" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": steer_id,
        "result": { "runId": "run_1", "messageId": "steer_msg_789" }
    })));

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "steer_msg_789",
                "content": { "type": "text", "text": "steer text consumed" },
                "_meta": { "goose": { "steer": true, "messageId": "steer_msg_789" } }
            }
        }
    })));

    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    assert!(!has_notice(&end_effs, "steer not consumed"));
}

#[test]
fn test_prompt_reply_success_and_cancellation_reasons() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("hello".into()));
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": { "stopReason": "end_turn" }
    })));
    // end_turn is quiet (no notice)
    assert!(!has_notice(&effs, "stopReason: end_turn"));

    // other stopReason (e.g. max_tokens) emits notice
    core.handle(Input::Line("hello max".into()));
    let effs_max = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 2,
        "result": { "stopReason": "max_tokens" }
    })));
    assert!(has_notice(&effs_max, "stopReason: max_tokens"));

    core.handle(Input::Line("hello 2".into()));
    let effs2 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 3,
        "result": { "stopReason": "cancelled" }
    })));
    assert!(has_notice(&effs2, "stopReason: cancelled"));

    core.handle(Input::Line("hello 3".into()));
    let effs3 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 4,
        "result": {
            "stopReason": "cancelled",
            "_meta": { "honk": { "reason": "not_delivered" } }
        }
    })));
    let notice3 = find_notice(&effs3, "your message did not run").unwrap();
    assert_eq!(notice3.kind, NoticeKind::Returned);
    assert_eq!(notice3.returned_text.as_deref(), Some("hello 3"));

    core.handle(Input::Line("hello 4".into()));
    let effs4 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 5,
        "result": {
            "stopReason": "cancelled",
            "_meta": { "honk": { "reason": "upstream_restart" } }
        }
    })));
    let notice4 = find_notice(&effs4, "your message did not run").unwrap();
    assert_eq!(notice4.kind, NoticeKind::Returned);
    assert_eq!(notice4.returned_text.as_deref(), Some("hello 4"));
}

#[test]
fn test_prompt_reply_lost_track_terminal() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("lost prompt".into()));
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": {
            "code": -32000,
            "message": "honkd lost track of this client_req_id; not resending"
        }
    })));
    assert!(core.prompt_sent().is_none());
    let notice = find_notice(&effs, "lost track").unwrap();
    assert_eq!(notice.kind, NoticeKind::Returned);
    assert_eq!(notice.returned_text.as_deref(), Some("lost prompt"));
}

#[test]
fn test_cancel_own_vs_foreign_vs_force_cancel_vs_idle() {
    let (mut core, _) = new_test_core();

    // Run state still Unknown after attach: refuse, never claim "nothing to cancel".
    let effs = core.handle(Input::Interrupt);
    assert!(!effs.iter().any(|e| matches!(e, Effect::Notify { .. })));
    assert!(has_notice(&effs, "/cancel!"));

    // Known idle: nothing to cancel.
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let effs = core.handle(Input::Interrupt);
    assert!(!effs.iter().any(|e| matches!(e, Effect::Notify { .. })));
    assert!(has_notice(&effs, "no active turn"));

    let effs_cmd = core.handle(Input::Line("/cancel".into()));
    assert!(!effs_cmd.iter().any(|e| matches!(e, Effect::Notify { .. })));

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "foreign_1" } }
            }
        }
    })));
    let foreign_effs = core.handle(Input::Interrupt);
    assert!(
        !foreign_effs
            .iter()
            .any(|e| matches!(e, Effect::Notify { .. }))
    );
    assert!(has_notice(&foreign_effs, "/cancel!"));

    let force_effs = core.handle(Input::Line("/cancel!".into()));
    let notify = force_effs
        .iter()
        .find(|e| matches!(e, Effect::Notify { method, .. } if method == "session/cancel"))
        .unwrap();
    let Effect::Notify { params, .. } = notify else {
        panic!()
    };
    assert_eq!(params["sessionId"], "test-session");

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));

    core.handle(Input::Line("prompt".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "own_1" } }
            }
        }
    })));
    let own_effs = core.handle(Input::Interrupt);
    assert!(
        own_effs
            .iter()
            .any(|e| matches!(e, Effect::Notify { method, .. } if method == "session/cancel"))
    );
}

#[test]
fn test_commands_help_quit_slash_slash() {
    let (mut core, _) = new_test_core();

    let help_effs = core.handle(Input::Line("/help".into()));
    let notice = find_notice(&help_effs, "/quit").unwrap();
    assert!(!notice.text.contains("/rK"));
    assert!(notice.text.contains("/approve"));
    assert!(notice.text.contains("/compact"));

    let unk_effs = core.handle(Input::Line("/foobar".into()));
    assert!(has_notice(&unk_effs, "unknown command: '/foobar'"));
    assert!(!unk_effs.iter().any(|e| matches!(e, Effect::Request { .. })));

    let esc_effs = core.handle(Input::Line("//hello".into()));
    let req = esc_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "/hello");

    let quit_effs = core.handle(Input::Line("/quit".into()));
    assert!(
        quit_effs
            .iter()
            .any(|e| matches!(e, Effect::Notify { method, .. } if method == "session/close"))
    );
    assert!(quit_effs.iter().any(|e| matches!(e, Effect::Exit(0))));

    let eof_effs = core.handle(Input::Eof);
    assert!(
        eof_effs
            .iter()
            .any(|e| matches!(e, Effect::Notify { method, .. } if method == "session/close"))
    );
    assert!(eof_effs.iter().any(|e| matches!(e, Effect::Exit(0))));
}

#[test]
fn test_transcript_effects_and_cursor() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 1,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    assert_eq!(core.cursor(), None);

    let update_frame = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "messageId": "msg_1",
                "content": { "type": "text", "text": "Replayed chunk" }
            },
            "_meta": {
                "honk": { "epoch": 1, "seq": 5 }
            }
        }
    });

    let effs = core.handle(Input::Frame(update_frame.clone()));
    let transcript = effs
        .iter()
        .find(|e| matches!(e, Effect::Transcript(_)))
        .unwrap();
    let Effect::Transcript(val) = transcript else {
        panic!()
    };
    assert_eq!(*val, update_frame);
    assert_eq!(core.cursor(), Some(Cursor { epoch: 1, seq: 5 }));

    let replay_done = json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 1, "seq": 10 }
    });
    let done_effs = core.handle(Input::Frame(replay_done.clone()));
    assert!(
        done_effs
            .iter()
            .any(|e| matches!(e, Effect::Transcript(v) if *v == replay_done))
    );
    assert_eq!(core.cursor(), Some(Cursor { epoch: 1, seq: 10 }));
}

#[test]
fn test_replay_phase_suppresses_live_actions() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 1,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    assert!(core.is_replaying());

    let replayed_perm = json!({
        "jsonrpc": "2.0",
        "id": "replayed-perm-1",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "replayed tool" },
            "options": [{ "optionId": "o1", "name": "o1", "kind": "allow_once" }]
        }
    });
    let effs_perm = core.handle(Input::Frame(replayed_perm));
    assert!(
        !effs_perm
            .iter()
            .any(|e| matches!(e, Effect::Respond { .. }))
    );
    assert!(!effs_perm.iter().any(|e| matches!(e, Effect::Notice(_))));

    let replayed_gap = json!({
        "jsonrpc": "2.0",
        "method": "_honk/gap",
        "params": { "sessionId": "test-session" }
    });
    let effs_gap = core.handle(Input::Frame(replayed_gap));
    assert!(!effs_gap.iter().any(|e| matches!(e, Effect::Notice(_))));

    let replayed_end = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    });
    let effs_end = core.handle(Input::Frame(replayed_end));
    assert!(!effs_end.iter().any(|e| matches!(e, Effect::Notice(_))));

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 1, "seq": 1 }
    })));
    assert!(!core.is_replaying());

    // Prompt sent so it's our turn
    core.handle(Input::Line("prompt for live turn".into()));
    let our_crid = core.prompt_sent().unwrap().crid.clone();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": our_crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_live" } }
            }
        }
    })));

    let live_perm = json!({
        "jsonrpc": "2.0",
        "id": "live-perm-1",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "live tool" },
            "options": [{ "optionId": "o1", "name": "o1", "kind": "allow_once" }]
        }
    });
    let effs_live = core.handle(Input::Frame(live_perm));
    assert!(
        effs_live
            .iter()
            .any(|e| matches!(e, Effect::Respond { .. }))
    );
}

#[test]
fn test_attach_request_and_id_allocation() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 1,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);

    let (id1, method1, params1) = core.attach_request();
    assert_eq!(id1, 1);
    assert_eq!(method1, "session/load");
    assert_eq!(params1["sessionId"], "test-session");
    assert_eq!(
        params1.pointer("/_meta/honk/tail_blocks"),
        Some(&json!(honk::chat::core::DEFAULT_TAIL_BLOCKS))
    );
    assert!(core.is_replaying());

    let (id2, method2, _) = core.attach_request();
    assert_eq!(id2, 2);
    assert_eq!(method2, "session/load");
}

#[test]
fn test_crid_uniqueness_with_seeds() {
    let now = Instant::now();
    let opts_a = ChatOpts {
        crid_seed: 0xaaaa_bbbb,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let opts_b = ChatOpts {
        crid_seed: 0xcccc_dddd,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };

    let mut core_a = ChatCore::new("session-a".into(), opts_a, now);
    let mut core_b = ChatCore::new("session-b".into(), opts_b, now);

    core_a.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "_honk/replay_done", "params": {"sessionId": "session-a", "epoch": 1, "seq": 0}})));
    core_b.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "_honk/replay_done", "params": {"sessionId": "session-b", "epoch": 1, "seq": 0}})));

    core_a.handle(Input::Line("hello".into()));
    core_b.handle(Input::Line("hello".into()));

    let crid_a = core_a.prompt_sent().unwrap().crid.clone();
    let crid_b = core_b.prompt_sent().unwrap().crid.clone();

    assert_eq!(crid_a, "honk-chat-00000000aaaabbbb-1");
    assert_eq!(crid_b, "honk-chat-00000000ccccdddd-1");
    assert_ne!(crid_a, crid_b);
}

#[test]
fn test_held_steers_moved_to_queue_when_prompt_clears_without_run() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt 1".into()));
    core.handle(Input::Line("held 1".into()));
    core.handle(Input::Line("held 2".into()));

    let fail_reply = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": { "code": -32602, "data": "session already has active run `run_other`; use steer" }
    });
    let effs = core.handle(Input::Frame(fail_reply));
    assert!(has_notice(&effs, "held lines moved to queue"));

    let q: Vec<String> = core.local_queue().iter().map(|(t, _)| t.clone()).collect();
    assert_eq!(q, vec!["prompt 1", "held 1", "held 2"]);
}

#[test]
fn test_line_queued_when_run_seen_but_run_already_idle() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));
    assert!(core.prompt_sent().unwrap().run_seen);

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    assert_eq!(*core.run_state(), RunState::Idle);

    let effs = core.handle(Input::Line("next line".into()));
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "next line");
    assert!(has_notice(&effs, "queued for next turn"));
}

#[test]
fn test_queue_drains_on_all_prompt_clearing_paths() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "session_info_update", "_meta": {"goose": {"activeRunId": "foreign"}}}}})));
    core.handle(Input::Line("queued 1".into()));
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "session_info_update", "_meta": {"goose": {"activeRunId": null}}}}})));
    assert_eq!(core.prompt_sent().unwrap().text, "queued 1");

    core.handle(Input::Line("queued 2".into()));
    let effs = core.handle(Input::Frame(
        json!({"jsonrpc": "2.0", "id": 1, "result": {"stopReason": "end_turn"}}),
    ));
    assert!(
        effs.iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
    );
    assert_eq!(core.prompt_sent().unwrap().text, "queued 2");

    let (mut core2, _) = new_test_core();
    core2.handle(Input::Line("p1".into()));
    core2.handle(Input::Line("p2".into()));
    let effs2 = core2.handle(Input::Frame(
        json!({"jsonrpc": "2.0", "id": 1, "error": {"code": -32600, "message": "fail"}}),
    ));
    assert!(
        effs2
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
    );
    assert_eq!(core2.prompt_sent().unwrap().text, "p2");
}

#[test]
fn test_clock_purity_and_deterministic_idle_detach() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 1,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "_honk/replay_done", "params": {"sessionId": "test-session", "epoch": 1, "seq": 0}})));

    let effs1 = core.handle(Input::Tick(now + Duration::from_secs(1799)));
    assert!(!core.is_detached());
    assert!(!effs1.iter().any(|e| matches!(e, Effect::Detach)));

    let effs2 = core.handle(Input::Tick(now + Duration::from_secs(1800)));
    assert!(core.is_detached());
    assert!(effs2.iter().any(|e| matches!(e, Effect::Detach)));
}

#[test]
fn test_detached_lines_buffered_and_processed_in_order_after_replay_done() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 1,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "_honk/replay_done", "params": {"sessionId": "test-session", "epoch": 1, "seq": 0}})));

    core.handle(Input::Tick(now + Duration::from_secs(1800)));
    assert!(core.is_detached());

    let effs1 = core.handle(Input::Line("wake 1".into()));
    assert!(effs1.iter().any(|e| matches!(e, Effect::Reattach)));

    let effs2 = core.handle(Input::Line("wake 2".into()));
    assert!(!effs2.iter().any(|e| matches!(e, Effect::Request { .. })));

    core.attach_request();
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "session_info_update", "_meta": {"goose": {"activeRunId": null}}}}})));

    let done_effs = core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "_honk/replay_done", "params": {"sessionId": "test-session", "epoch": 2, "seq": 5}})));

    let prompt = done_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { params, .. } = prompt else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "wake 1");
    assert!(core.prompt_sent().is_some());
    let crid = core.prompt_sent().unwrap().crid.clone();
    assert_eq!(core.prompt_sent().unwrap().text, "wake 1");

    // Echo arrives for wake 1
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));

    // When run starts, it is Own and wake 2 is steered!
    let run_start_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_wake" } }
            }
        }
    })));
    let steer = run_start_effs.iter().find(|e| matches!(e, Effect::Request { method, .. } if method == "_goose/unstable/session/steer")).unwrap();
    let Effect::Request { params, .. } = steer else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "wake 2");
}

#[test]
fn test_lost_track_matches_text_not_code_32000_alone() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt 1".into()));

    let err_other = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": {
            "code": -32000,
            "message": "held-session limit reached"
        }
    });
    let effs = core.handle(Input::Frame(err_other));
    let notice = find_notice(&effs, "held-session limit reached").unwrap();
    assert_eq!(notice.kind, NoticeKind::Returned);
    assert!(!notice.text.contains("lost track"));
    assert_eq!(notice.returned_text.as_deref(), Some("prompt 1"));
}

#[test]
fn test_steer_race_chunk_before_reply() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("init".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    let steer_effs = core.handle(Input::Line("steer msg".into()));
    let steer_id = steer_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_goose/unstable/session/steer" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "steer_early_123",
                "content": { "type": "text", "text": "steer msg" }
            }
        }
    })));

    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": steer_id,
        "result": { "runId": "run_1", "messageId": "steer_early_123" }
    })));
    // steer accepted notice is dropped (consumed steer appears as user block)
    assert!(!has_notice(&reply_effs, "steer accepted"));

    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    assert!(!has_notice(&end_effs, "steer not consumed"));
}

#[test]
fn test_steer_race_reply_after_run_ended() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("init".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    let steer_effs = core.handle(Input::Line("steer msg".into()));
    let steer_id = steer_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_goose/unstable/session/steer" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));

    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": steer_id,
        "result": { "runId": "run_1", "messageId": "steer_late_123" }
    })));
    assert!(has_notice(&reply_effs, "steer not consumed"));
}

#[test]
fn test_steer_race_unconsumed_before_reply() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("init".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    let steer_effs = core.handle(Input::Line("steer msg".into()));
    let steer_id = steer_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_goose/unstable/session/steer" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/steer_unconsumed",
        "params": { "sessionId": "test-session", "messageId": "steer_pre_unconsumed" }
    })));

    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": steer_id,
        "result": { "runId": "run_1", "messageId": "steer_pre_unconsumed" }
    })));
    assert!(has_notice(&reply_effs, "steer not consumed"));
}

#[test]
fn test_disconnected_resets_run_state_and_ownership_to_unknown() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "own_1" } }
            }
        }
    })));
    assert_eq!(*core.run_state(), RunState::Running("own_1".into()));
    assert_eq!(core.ownership(), Ownership::Own);

    core.handle(Input::Disconnected);
    assert_eq!(*core.run_state(), RunState::Unknown);
    assert_eq!(core.ownership(), Ownership::Unknown);
    assert!(core.prompt_sent().is_some());
    assert!(core.is_replaying());
}

#[test]
fn test_reconnect_resends_prompt_with_same_crid() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt before disconnect".into()));
    let prompt_sent = core.prompt_sent().unwrap();
    assert_eq!(prompt_sent.crid, "honk-chat-0000000000001234-1");
    assert_eq!(prompt_sent.req_id, 1);

    core.handle(Input::Line("steer before disconnect".into()));

    let disc_effs = core.handle(Input::Disconnected);
    assert!(has_notice(&disc_effs, "disconnected; reconnecting..."));
    // Subsequent disconnect during same outage does not duplicate notice
    let disc_effs2 = core.handle(Input::Disconnected);
    assert!(!has_notice(&disc_effs2, "disconnected; reconnecting..."));

    let conn_effs = core.handle(Input::Connected);
    // connected notice dropped
    assert!(!has_notice(&conn_effs, "connected"));

    let resend_req = conn_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { id, params, .. } = resend_req else {
        panic!()
    };
    assert_eq!(*id, 2);
    assert_eq!(
        params["_meta"]["honk"]["client_req_id"],
        "honk-chat-0000000000001234-1"
    );
    assert_eq!(params["prompt"][0]["text"], "prompt before disconnect");

    let prompt_sent_after = core.prompt_sent().unwrap();
    assert_eq!(prompt_sent_after.crid, "honk-chat-0000000000001234-1");
    assert_eq!(prompt_sent_after.req_id, 2);
}

#[test]
fn test_evicted_and_gap_frames() {
    let (mut core, _) = new_test_core();

    let gap_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/gap",
        "params": { "sessionId": "test-session" }
    })));
    assert!(has_notice(&gap_effs, "frame gap detected"));

    let evicted_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/evicted",
        "params": { "sessionId": "test-session" }
    })));
    assert!(evicted_effs.iter().any(|e| matches!(e, Effect::Reattach)));
    assert!(has_notice(
        &evicted_effs,
        "session evicted; re-attaching..."
    ));
}

#[test]
fn test_run_end_before_prompt_reply() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("p1".into()));
    core.handle(Input::Line("held_or_queued".into()));

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_early_end" } }
            }
        }
    })));

    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    assert_eq!(*core.run_state(), RunState::Idle);
    assert!(
        !end_effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
    );

    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": { "stopReason": "end_turn" }
    })));
    // end_turn is quiet
    assert!(!has_notice(&reply_effs, "stopReason: end_turn"));
    assert_eq!(*core.run_state(), RunState::Idle);
}

#[test]
fn test_multiple_lines_while_detached() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 0x9999,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "_honk/replay_done", "params": {"sessionId": "test-session", "epoch": 1, "seq": 0}})));

    core.handle(Input::Tick(now + Duration::from_secs(1800)));
    assert!(core.is_detached());

    core.handle(Input::Line("line 1".into()));
    core.handle(Input::Line("line 2".into()));
    core.handle(Input::Line("line 3".into()));

    let done_effs = core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "_honk/replay_done", "params": {"sessionId": "test-session", "epoch": 2, "seq": 0}})));

    let prompt = done_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { params, .. } = prompt else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "line 1");
    let crid = core.prompt_sent().unwrap().crid.clone();

    // Echo arrives for line 1
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));

    let run_start_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_multi" } }
            }
        }
    })));

    let steers: Vec<String> = run_start_effs
        .iter()
        .filter_map(|e| match e {
            Effect::Request { method, params, .. } if method == "_goose/unstable/session/steer" => {
                Some(params["prompt"][0]["text"].as_str().unwrap().to_string())
            }
            _ => None,
        })
        .collect();
    assert_eq!(steers, vec!["line 2", "line 3"]);
}

#[test]
fn test_disconnect_with_held_steers() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt 1".into()));
    core.handle(Input::Line("held steer".into()));

    let disc_effs = core.handle(Input::Disconnected);
    assert!(has_notice(&disc_effs, "disconnected; reconnecting..."));

    core.handle(Input::Connected);
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "_honk/replay_done", "params": {"sessionId": "test-session", "epoch": 2, "seq": 0}})));

    let fail_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 2,
        "error": { "code": -32600, "message": "fail" }
    })));
    let prompt2 = fail_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { params, .. } = prompt2 else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "held steer");
}

#[test]
fn test_prompt_error_with_non_empty_queue() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "foreign_1" } }
            }
        }
    })));
    core.handle(Input::Line("item 1".into()));
    core.handle(Input::Line("item 2".into()));
    core.handle(Input::Line("item 3".into()));

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    assert_eq!(core.prompt_sent().unwrap().text, "item 1");
    assert_eq!(core.local_queue().len(), 2);

    let err_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": { "code": -32000, "message": "temporary upstream failure" }
    })));
    assert!(has_notice(&err_effs, "temporary upstream failure"));
    assert!(has_notice(&err_effs, "your message did not run: item 1"));

    let next_prompt = err_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { params, .. } = next_prompt else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "item 2");
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "item 3");
}

#[test]
fn test_turn_failed_error_shows_notice_with_no_returned_text_extended_shape() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("run something".into()));
    assert_eq!(core.prompt_sent().unwrap().text, "run something");

    let err_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": {
            "code": -32603,
            "message": "Internal error",
            "data": {
                "reason": "turn_failed",
                "kind": "provider",
                "message": "overloaded"
            }
        }
    })));

    let notice_eff = err_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("notice effect emitted");

    assert_eq!(notice_eff.kind, NoticeKind::Error);
    assert_eq!(notice_eff.returned_text, None);
    assert!(notice_eff.text.contains("turn failed"));
    assert!(notice_eff.text.contains("provider"));
    assert!(notice_eff.text.contains("overloaded"));
    assert!(!notice_eff.text.contains("your message did not run"));
}

#[test]
fn test_turn_failed_error_shows_notice_stock_shape() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("run something".into()));
    assert_eq!(core.prompt_sent().unwrap().text, "run something");

    let err_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": {
            "code": -32603,
            "message": "Turn failed in agent",
            "data": {
                "reason": "turn_failed"
            }
        }
    })));

    let notice_eff = err_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("notice effect emitted");

    assert_eq!(notice_eff.kind, NoticeKind::Error);
    assert_eq!(notice_eff.returned_text, None);
    assert_eq!(notice_eff.text, "turn failed: Turn failed in agent");
}

#[test]
fn test_turn_failed_error_code_32000_auth() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("run something".into()));

    let err_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": {
            "code": -32000,
            "message": "Unauthorized model access",
            "data": {
                "reason": "turn_failed",
                "kind": "refusal",
                "message": "Model key expired"
            }
        }
    })));

    let notice_eff = err_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("notice effect emitted");

    assert_eq!(notice_eff.kind, NoticeKind::Error);
    assert_eq!(notice_eff.returned_text, None);
    assert!(notice_eff.text.contains("turn failed"));
    assert!(notice_eff.text.contains("refusal"));
    assert!(notice_eff.text.contains("Model key expired"));
    assert!(!notice_eff.text.contains("your message did not run"));
}

#[test]
fn test_replayed_active_run_id_and_request_permission_do_not_trigger_live_behaviour() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 1,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: None,
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    assert!(core.is_replaying());

    let r1 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "replayed_run" } }
            }
        }
    })));
    assert_eq!(*core.run_state(), RunState::Running("replayed_run".into()));
    assert!(!r1.iter().any(|e| matches!(
        e,
        Effect::Notice(_) | Effect::Request { .. } | Effect::Notify { .. }
    )));

    let r2 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    assert_eq!(*core.run_state(), RunState::Idle);
    assert!(!r2.iter().any(|e| matches!(
        e,
        Effect::Notice(_) | Effect::Request { .. } | Effect::Notify { .. }
    )));

    let r3 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": "replayed-perm",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "hist_tool" },
            "options": [{ "optionId": "o", "name": "o", "kind": "allow_always" }]
        }
    })));
    assert!(
        !r3.iter()
            .any(|e| matches!(e, Effect::Respond { .. } | Effect::Notice(_)))
    );
}

#[test]
fn test_review_scenario_a_reconnect_replay_echo_does_not_grant_own_to_foreign_run() {
    let (mut core, _) = new_test_core();
    // 1. Prompt crid-1 completes
    core.handle(Input::Line("prompt 1".into()));
    let crid1 = core.prompt_sent().unwrap().crid.clone();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid1 } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": { "stopReason": "end_turn" }
    })));
    assert_eq!(*core.run_state(), RunState::Idle);

    // 2. Disconnect + reconnect
    core.handle(Input::Disconnected);
    core.handle(Input::Connected);

    // Replay includes crid-1 echo
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid1 } } }
            }
        }
    })));

    // Replay done
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 2, "seq": 5 }
    })));

    // 3. Foreign run starts (no echo)
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_foreign_x" } }
            }
        }
    })));

    // MUST be Foreign!
    assert_eq!(core.ownership(), Ownership::Foreign);

    // Its permission request is NOT answered
    let perm_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": "foreign-perm-req",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "foreign shell" },
            "options": [{ "optionId": "o1", "name": "o1", "kind": "allow_once" }]
        }
    })));
    assert!(
        !perm_effs
            .iter()
            .any(|e| matches!(e, Effect::Respond { .. }))
    );
    assert!(has_notice(&perm_effs, "another client's turn"));

    // Ctrl-C is refused
    let cancel_effs = core.handle(Input::Interrupt);
    assert!(
        !cancel_effs
            .iter()
            .any(|e| matches!(e, Effect::Notify { method, .. } if method == "session/cancel"))
    );
    assert!(has_notice(&cancel_effs, "/cancel!"));
}

#[test]
fn test_review_scenario_b_foreign_run_active_old_crid_echo_stays_foreign() {
    let (mut core, _) = new_test_core();
    // Prompt 1
    core.handle(Input::Line("prompt 1".into()));
    let crid1 = core.prompt_sent().unwrap().crid.clone();
    // Complete prompt 1
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "user_message_chunk", "_meta": {"honk": {"source": {"client_req_id": crid1}}}}}})));
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "session_info_update", "_meta": {"goose": {"activeRunId": "run_1"}}}}})));
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "session_info_update", "_meta": {"goose": {"activeRunId": null}}}}})));
    core.handle(Input::Frame(
        json!({"jsonrpc": "2.0", "id": 1, "result": {"stopReason": "end_turn"}}),
    ));

    // Foreign run starts
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_foreign_2" } }
            }
        }
    })));
    assert_eq!(core.ownership(), Ownership::Foreign);

    // Held line
    core.handle(Input::Line("steer attempt".into()));

    // An echo with an old crid of ours arrives
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid1 } } }
            }
        }
    })));

    // Must STAY Foreign! No steer request emitted!
    assert_eq!(core.ownership(), Ownership::Foreign);
    assert!(!effs.iter().any(
        |e| matches!(e, Effect::Request { method, .. } if method == "_goose/unstable/session/steer")
    ));
}

#[test]
fn test_review_scenario_c_reset_mid_session_replays_no_live_effects() {
    let (mut core, _) = new_test_core();

    // Reset arrives mid-session
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/reset",
        "params": { "sessionId": "test-session", "epoch": 2 }
    })));
    assert!(core.is_replaying());

    // During this replay phase, replayed activeRunId and permission must have no live effects
    let r1 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_replayed" } }
            }
        }
    })));
    assert!(
        !r1.iter()
            .any(|e| matches!(e, Effect::Notice(_) | Effect::Request { .. }))
    );

    let r2 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": "perm-replayed",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "replayed tool" },
            "options": [{ "optionId": "o1", "name": "o1", "kind": "allow_once" }]
        }
    })));
    assert!(
        !r2.iter()
            .any(|e| matches!(e, Effect::Respond { .. } | Effect::Notice(_)))
    );
}

#[test]
fn test_review_scenario_d_held_lines_with_run_seen_true_and_error_reply_queued() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("prompt 1".into()));
    let crid1 = core.prompt_sent().unwrap().crid.clone();

    // Echo + run start -> run_seen is true
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid1 } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));
    assert!(core.prompt_sent().unwrap().run_seen);

    // Run ends before prompt reply
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));

    // User types line while prompt is still in flight: queued
    core.handle(Input::Line("follow up line".into()));

    // Prompt reply fails with an error
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "error": { "code": -32600, "message": "unexpected failure" }
    })));

    // The queued line must be dispatched as prompt now!
    let next_prompt = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { params, .. } = next_prompt else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "follow up line");
}

#[test]
fn test_review_scenario_e_approve_then_reoffer_answered_same_way_no_double() {
    let (mut core, _) = new_test_core();
    // Foreign turn
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "foreign_run" } }
            }
        }
    })));

    let perm_frame = json!({
        "jsonrpc": "2.0",
        "id": "perm-id-1",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "bash command" },
            "options": [
                { "optionId": "allow_once_opt", "name": "once", "kind": "allow_once" }
            ]
        }
    });
    core.handle(Input::Frame(perm_frame.clone()));

    // Human approves with /approve
    let app_effs = core.handle(Input::Line("/approve".into()));
    let resp1 = app_effs
        .iter()
        .find(|e| matches!(e, Effect::Respond { .. }))
        .unwrap();
    let Effect::Respond { id, result } = resp1 else {
        panic!()
    };
    assert_eq!(id, "perm-id-1");
    assert_eq!(result["outcome"]["optionId"], "allow_once_opt");

    // Server re-offers the same request (e.g. upstream failed and honkd re-offers)
    let reoffer_effs = core.handle(Input::Frame(perm_frame));
    // Automatically re-answered identically!
    let resp2 = reoffer_effs
        .iter()
        .find(|e| matches!(e, Effect::Respond { .. }))
        .unwrap();
    let Effect::Respond {
        id: id2,
        result: result2,
    } = resp2
    else {
        panic!()
    };
    assert_eq!(id2, "perm-id-1");
    assert_eq!(result2["outcome"]["optionId"], "allow_once_opt");
}

#[test]
fn test_review_scenario_f_unknown_prompt_in_flight_ctrl_c_refused() {
    let (mut core, _) = new_test_core();
    // Prompt in flight while run_state is Unknown (no run announced yet)
    core.handle(Input::Line("unstarted prompt".into()));
    assert_eq!(*core.run_state(), RunState::Unknown);
    assert_eq!(core.ownership(), Ownership::Unknown);
    assert!(core.prompt_sent().is_some());

    // Ctrl-C must be REFUSED because ownership is not Own!
    let cancel_effs = core.handle(Input::Interrupt);
    assert!(
        !cancel_effs
            .iter()
            .any(|e| matches!(e, Effect::Notify { method, .. } if method == "session/cancel"))
    );
    assert!(has_notice(&cancel_effs, "/cancel!"));
}

#[test]
fn test_reset_clears_run_state_and_ownership_and_refuses_cancel() {
    let (mut core, _) = new_test_core();
    // 1. Send prompt
    core.handle(Input::Line("prompt 1".into()));
    let crid1 = core.prompt_sent().unwrap().crid.clone();
    // Echo arrives
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid1 } } }
            }
        }
    })));
    // Active run announced -> Own
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));
    assert_eq!(core.ownership(), Ownership::Own);
    assert_eq!(*core.run_state(), RunState::Running("run_1".into()));

    // 2. _honk/reset arrives mid-run
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/reset",
        "params": { "sessionId": "test-session", "epoch": 2 }
    })));
    // Reset MUST set run_state = Unknown and run_ownership = Unknown, and is_replaying = true
    assert_eq!(*core.run_state(), RunState::Unknown);
    assert_eq!(core.ownership(), Ownership::Unknown);
    assert!(core.is_replaying());

    // While replaying, Ctrl-C must be refused!
    let cancel_during_replay = core.handle(Input::Interrupt);
    assert!(
        !cancel_during_replay
            .iter()
            .any(|e| matches!(e, Effect::Notify { method, .. } if method == "session/cancel"))
    );
    assert!(has_notice(&cancel_during_replay, "/cancel!"));

    // Replay frames with NO activeRunId frames
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "messageId": "msg_chunk_1",
                "content": { "type": "text", "text": "replayed text" }
            }
        }
    })));

    // replay_done arrives
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 2, "seq": 5 }
    })));
    assert!(!core.is_replaying());
    assert_eq!(*core.run_state(), RunState::Unknown);
    assert_eq!(core.ownership(), Ownership::Unknown);

    // After replay_done, Ctrl-C must still be refused because ownership is Unknown!
    let cancel_after_replay = core.handle(Input::Interrupt);
    assert!(
        !cancel_after_replay
            .iter()
            .any(|e| matches!(e, Effect::Notify { method, .. } if method == "session/cancel"))
    );
    assert!(has_notice(&cancel_after_replay, "/cancel!"));

    // Line typed while prompt 1 is still in flight: queued in local_queue
    core.handle(Input::Line("second line".into()));
    assert_eq!(core.local_queue().len(), 1);

    // Prompt reply arrives (stopReason cancelled, reason upstream_restart)
    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "result": {
            "stopReason": "cancelled",
            "_meta": { "honk": { "reason": "upstream_restart" } }
        }
    })));

    // Queued lines drain!
    let next_prompt = reply_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { params, .. } = next_prompt else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "second line");
}

#[test]
fn test_reconnect_reclaims_own_turn_when_replay_contains_echo() {
    let (mut core, _) = new_test_core();
    // 1. Send prompt -> crid1
    core.handle(Input::Line("gated prompt".into()));
    let crid1 = core.prompt_sent().unwrap().crid.clone();

    // 2. Disconnect mid-turn
    core.handle(Input::Disconnected);
    assert_eq!(core.ownership(), Ownership::Unknown);

    // 3. Connect (reconnect) -> prompt re-sent with crid1
    core.handle(Input::Connected);

    // 4. Replay arrives: contains our echo + activeRunId
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid1 } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "gated_run_1" } }
            }
        }
    })));

    // 5. replay_done arrives
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 2, "seq": 10 }
    })));

    // Ownership must be RECLAIMED as Own!
    assert_eq!(core.ownership(), Ownership::Own);
    assert_eq!(*core.run_state(), RunState::Running("gated_run_1".into()));

    // Live permission arrives -> auto-approved!
    let perm_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": "perm-gated",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "gated tool" },
            "options": [{ "optionId": "allow_once", "name": "once", "kind": "allow_once" }]
        }
    })));
    assert!(
        perm_effs
            .iter()
            .any(|e| matches!(e, Effect::Respond { .. }))
    );
    assert!(has_notice(&perm_effs, "auto-approved: gated tool"));

    // Ctrl-C arrives -> cancels!
    let cancel_effs = core.handle(Input::Interrupt);
    assert!(
        cancel_effs
            .iter()
            .any(|e| matches!(e, Effect::Notify { method, .. } if method == "session/cancel"))
    );
    assert!(has_notice(&cancel_effs, "cancelling turn..."));
}

#[test]
fn test_reconnect_foreign_run_with_old_crid_stays_non_own() {
    let (mut core, _) = new_test_core();
    // 1. Prompt 0 completes
    core.handle(Input::Line("prompt 0".into()));
    let crid0 = core.prompt_sent().unwrap().crid.clone();
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "user_message_chunk", "_meta": {"honk": {"source": {"client_req_id": crid0}}}}}})));
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "session_info_update", "_meta": {"goose": {"activeRunId": "run_0"}}}}})));
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "session_info_update", "_meta": {"goose": {"activeRunId": null}}}}})));
    core.handle(Input::Frame(
        json!({"jsonrpc": "2.0", "id": 1, "result": {"stopReason": "end_turn"}}),
    ));

    // 2. New prompt 1 sent
    core.handle(Input::Line("prompt 1".into()));
    let crid1 = core.prompt_sent().unwrap().crid.clone();
    assert_ne!(crid0, crid1);

    // 3. Disconnect mid-turn
    core.handle(Input::Disconnected);

    // 4. Reconnect
    core.handle(Input::Connected);

    // Replay contains old crid0 echo, then null, then foreign run start
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "user_message_chunk", "_meta": {"honk": {"source": {"client_req_id": crid0}}}}}})));
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "session_info_update", "_meta": {"goose": {"activeRunId": null}}}}})));
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "session/update", "params": {"update": {"sessionUpdate": "session_info_update", "_meta": {"goose": {"activeRunId": "foreign_run_xyz"}}}}})));

    // replay_done
    core.handle(Input::Frame(json!({"jsonrpc": "2.0", "method": "_honk/replay_done", "params": {"sessionId": "test-session", "epoch": 2, "seq": 20}})));

    // Must NOT be Own!
    assert_ne!(core.ownership(), Ownership::Own);

    // Permission request must NOT be auto-approved
    let perm_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": "foreign-perm",
        "method": "session/request_permission",
        "params": {
            "sessionId": "test-session",
            "toolCall": { "title": "foreign tool" },
            "options": [{ "optionId": "o", "name": "o", "kind": "allow_once" }]
        }
    })));
    assert!(
        !perm_effs
            .iter()
            .any(|e| matches!(e, Effect::Respond { .. }))
    );
    assert!(has_notice(&perm_effs, "another client's turn"));

    // Ctrl-C must be refused
    let cancel_effs = core.handle(Input::Interrupt);
    assert!(
        !cancel_effs
            .iter()
            .any(|e| matches!(e, Effect::Notify { method, .. } if method == "session/cancel"))
    );
    assert!(has_notice(&cancel_effs, "/cancel!"));
}

#[test]
fn test_prompt_params_carry_max_turns_when_set() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 0x1234,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: Some(5),
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 1, "seq": 0 }
    })));

    let effs = core.handle(Input::Line("hello".into()));
    let prompt = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { params, .. } = prompt else {
        panic!()
    };
    assert_eq!(params["_meta"]["goose"]["maxTurns"], 5);
    assert!(params["_meta"]["honk"]["client_req_id"].is_string());
}

#[test]
fn test_prompt_params_omit_max_turns_when_unset() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("hello".into()));
    let prompt = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { params, .. } = prompt else {
        panic!()
    };
    assert!(params["_meta"]["goose"].is_null());
    assert!(params["_meta"]["honk"]["client_req_id"].is_string());
}

#[test]
fn test_prompt_re_send_keeps_max_turns() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 0x1234,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: Some(3),
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 1, "seq": 0 }
    })));

    core.handle(Input::Line("hello".into()));
    core.handle(Input::Disconnected);
    let reconnected_effs = core.handle(Input::Connected);

    let resend = reconnected_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request { params, .. } = resend else {
        panic!()
    };
    assert_eq!(params["_meta"]["goose"]["maxTurns"], 3);
}

#[test]
fn test_turns_slash_command_updates_subsequent_prompts() {
    let (mut core, _) = new_test_core();

    // /turns 7 updates max_turns
    let effs1 = core.handle(Input::Line("/turns 7".into()));
    assert!(has_notice(&effs1, "max_turns set to 7"));

    let effs_p1 = core.handle(Input::Line("prompt 1".into()));
    let p1 = effs_p1
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request {
        params: params1, ..
    } = p1
    else {
        panic!()
    };
    assert_eq!(params1["_meta"]["goose"]["maxTurns"], 7);

    // Turn finishes
    let req_id1 = core.prompt_sent().unwrap().req_id;
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id1,
        "result": { "stopReason": "end_turn" }
    })));
    let crid1 = "honk-chat-0000000000001234-1";
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "u1",
                "content": { "type": "text", "text": "prompt 1" },
                "_meta": { "honk": { "source": { "client_req_id": crid1 } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "activeRunId": null } } } }
    })));

    // /turns off clears it
    let effs2 = core.handle(Input::Line("/turns off".into()));
    assert!(has_notice(&effs2, "max_turns disabled"));

    let effs_p2 = core.handle(Input::Line("prompt 2".into()));
    let p2 = effs_p2
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .unwrap();
    let Effect::Request {
        params: params2, ..
    } = p2
    else {
        panic!()
    };
    assert!(params2["_meta"]["goose"].is_null());
}

#[test]
fn test_turns_slash_command_invalid_argument() {
    let (mut core, _) = new_test_core();

    let effs0 = core.handle(Input::Line("/turns 0".into()));
    assert!(has_notice(&effs0, "invalid /turns argument"));
    assert_eq!(core.max_turns(), None);

    let effs_abc = core.handle(Input::Line("/turns abc".into()));
    assert!(has_notice(&effs_abc, "invalid /turns argument"));
    assert_eq!(core.max_turns(), None);
}

#[test]
fn test_steer_does_not_carry_max_turns() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 0x1234,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: Some(10),
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 1, "seq": 0 }
    })));

    // Prompt 1
    core.handle(Input::Line("prompt 1".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    // Echo confirms own turn
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "u1",
                "content": { "type": "text", "text": "prompt 1" },
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "activeRunId": "run_1" } } } }
    })));

    // While own turn is running, line becomes a steer
    let steer_effs = core.handle(Input::Line("steer text".into()));
    let steer = steer_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_goose/unstable/session/steer"))
        .unwrap();
    let Effect::Request { params, .. } = steer else {
        panic!()
    };
    assert!(params.get("_meta").is_none());
}

#[test]
fn test_compact_idle_sends_prompt() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/compact".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send session/prompt request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "/compact");
    assert!(core.prompt_sent().is_some());
    assert_eq!(core.prompt_sent().unwrap().text, "/compact");
}

#[test]
fn test_compact_idle_preserves_max_turns() {
    let now = Instant::now();
    let opts = ChatOpts {
        crid_seed: 0x1234,
        idle_timeout: Some(Duration::from_secs(1800)),
        max_turns: Some(5),
    };
    let mut core = ChatCore::new("test-session".into(), opts, now);
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 1, "seq": 0 }
    })));

    let effs = core.handle(Input::Line("/compact".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send session/prompt request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "/compact");
    assert_eq!(params["_meta"]["goose"]["maxTurns"], 5);
}

#[test]
fn test_compact_with_args_rejected() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/compact now".into()));
    assert!(has_notice(&effs, "/compact takes no arguments"));
    assert!(core.prompt_sent().is_none());
    assert_eq!(core.queued_len(), 0);
    assert!(!effs.iter().any(|e| matches!(e, Effect::Request { .. })));
}

#[test]
fn test_compact_queued_during_own_run_no_steer() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("run something".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();

    // Confirm own run
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "u1",
                "content": { "type": "text", "text": "run something" },
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_own" } }
            }
        }
    })));
    assert_eq!(core.ownership(), Ownership::Own);

    // Issue /compact while own run is active
    let effs = core.handle(Input::Line("/compact".into()));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method.contains("steer"))),
        "should not emit steer request for /compact"
    );
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt")),
        "should not emit prompt request immediately"
    );
    assert!(has_notice(
        &effs,
        "compaction queued; it runs after the current turn ends"
    ));
    assert_eq!(core.queued_len(), 1);
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "/compact");
    assert!(core.held_steers().is_empty());

    // Run ends upstream and prompt response returns
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let prompt_req_id = core.prompt_sent().unwrap().req_id;
    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": prompt_req_id,
        "result": { "stopReason": "end_turn" }
    })));

    // After turn ends, prompt for /compact is sent!
    let req = end_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send /compact prompt after own run ends");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "/compact");
    assert_eq!(core.queued_len(), 0);
    assert!(core.local_queue().is_empty());
    assert!(core.held_steers().is_empty());
}

#[test]
fn test_compact_queued_while_prompt_sent_before_run_starts() {
    let (mut core, _) = new_test_core();
    // 1. Send normal prompt "initial prompt"
    core.handle(Input::Line("initial prompt".into()));
    assert!(core.prompt_sent().is_some());
    assert!(!core.run_state().is_running());
    let crid = core.prompt_sent().unwrap().crid.clone();
    let prompt_req_id = core.prompt_sent().unwrap().req_id;

    // 2. Type /compact while prompt is sent but run has not started
    let effs = core.handle(Input::Line("/compact".into()));
    assert!(has_notice(
        &effs,
        "compaction queued; it runs after the current turn ends"
    ));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method.contains("steer"))),
        "should not emit steer request for /compact"
    );
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt")),
        "should not emit prompt request immediately"
    );
    // Exact placement: goes to local_queue, never held_steers
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "/compact");
    assert!(core.held_steers().is_empty());

    // 3. Now the initial prompt's turn starts (echo + activeRunId)
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "u_init",
                "content": { "type": "text", "text": "initial prompt" },
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    let run_start_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_initial" } }
            }
        }
    })));
    assert_eq!(core.ownership(), Ownership::Own);
    // Crucial check: /compact was NOT held for steer and was NOT steered on run start
    assert!(
        !run_start_effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method.contains("steer"))),
        "/compact must never be steered into run"
    );
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "/compact");
    assert!(core.held_steers().is_empty());

    // 4. Initial turn finishes
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": prompt_req_id,
        "result": { "stopReason": "end_turn" }
    })));

    // 5. /compact goes out as a prompt only after that run ends
    let req = end_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send /compact prompt after initial run ends");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "/compact");
    assert!(core.local_queue().is_empty());
    assert!(core.held_steers().is_empty());
}

#[test]
fn test_compact_queued_behind_another_queued_line() {
    let (mut core, _) = new_test_core();
    // Foreign run starts
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "foreign_run_1" } }
            }
        }
    })));

    // Queue regular message "a"
    core.handle(Input::Line("a".into()));
    // Queue /compact
    let effs = core.handle(Input::Line("/compact".into()));
    assert!(has_notice(
        &effs,
        "compaction queued; it runs after the current turn ends"
    ));
    assert_eq!(core.queued_len(), 2);

    // Foreign run ends
    let drain_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));

    // "a" should be sent as prompt, NOT /compact
    let req = drain_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send prompt for 'a'");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "a");
    assert_eq!(core.queued_len(), 1);

    // "a" starts its own run
    let crid_a = core.prompt_sent().unwrap().crid.clone();
    let prompt_req_id = core.prompt_sent().unwrap().req_id;
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "ua",
                "content": { "type": "text", "text": "a" },
                "_meta": { "honk": { "source": { "client_req_id": crid_a } } }
            }
        }
    })));
    let run_start_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_a" } }
            }
        }
    })));
    // Assert no steer emitted for /compact
    assert!(
        !run_start_effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method.contains("steer"))),
        "queued /compact must NOT be steered into run 'a'"
    );

    // "a" finishes
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": prompt_req_id,
        "result": { "stopReason": "end_turn" }
    })));

    // Now /compact is sent as prompt!
    let req2 = end_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send /compact prompt after 'a' ends");
    let Effect::Request { params: p2, .. } = req2 else {
        panic!()
    };
    assert_eq!(p2["prompt"][0]["text"], "/compact");
    assert_eq!(core.queued_len(), 0);
}

#[test]
fn test_drop_command_clears_compact() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "foreign_run" } }
            }
        }
    })));

    core.handle(Input::Line("msg 1".into()));
    core.handle(Input::Line("/compact".into()));
    assert_eq!(core.queued_len(), 2);

    let drop_effs = core.handle(Input::Line("/drop".into()));
    assert_eq!(core.queued_len(), 0);
    assert!(has_notice(&drop_effs, "dropped 2 queued message(s)"));

    // When foreign run ends, nothing is sent
    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    assert!(!end_effs.iter().any(|e| matches!(e, Effect::Request { .. })));
}

#[test]
fn test_compact_buffered_while_detached() {
    let (mut core, _) = new_test_core();
    // Simulate idle detach
    core.handle(Input::Tick(Instant::now() + Duration::from_secs(3600)));
    assert!(core.is_detached());

    let effs = core.handle(Input::Line("/compact".into()));
    assert!(effs.iter().any(|e| matches!(e, Effect::Reattach)));
    assert_eq!(core.queued_len(), 1);

    // Replay finishes
    let replay_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 2, "seq": 0 }
    })));

    let req = replay_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send /compact prompt after replay done");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "/compact");
}

#[test]
fn test_compact_inflight_own_running_queues_line_no_steer() {
    let (mut core, _) = new_test_core();
    // 1. Send /compact prompt
    core.handle(Input::Line("/compact".into()));
    assert!(core.prompt_sent().is_some());
    let crid = core.prompt_sent().unwrap().crid.clone();
    let prompt_req_id = core.prompt_sent().unwrap().req_id;

    // 2. /compact run starts (echo + activeRunId)
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "u_compact",
                "content": { "type": "text", "text": "/compact" },
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_compact" } }
            }
        }
    })));
    assert_eq!(*core.run_state(), RunState::Running("run_compact".into()));
    assert_eq!(core.ownership(), Ownership::Own);

    // 3. User types a line while /compact is running (Own+Running)
    let effs = core.handle(Input::Line("message during compaction".into()));
    // Must NOT steer!
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method.contains("steer"))),
        "lines typed during compaction must not steer"
    );
    assert!(has_notice(
        &effs,
        "compaction running; message queued for after it ends"
    ));
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "message during compaction");
    assert!(core.held_steers().is_empty());

    // 4. Compaction finishes
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": prompt_req_id,
        "result": { "stopReason": "end_turn" }
    })));

    // 5. Queued message is sent as prompt
    let req = end_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send queued message prompt after compaction ends");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "message during compaction");
    assert!(core.local_queue().is_empty());
}

#[test]
fn test_compact_inflight_line_typed_before_run_announced_queues_no_held_steer() {
    let (mut core, _) = new_test_core();
    // 1. Send /compact prompt
    core.handle(Input::Line("/compact".into()));
    let crid = core.prompt_sent().unwrap().crid.clone();
    let prompt_req_id = core.prompt_sent().unwrap().req_id;

    // 2. Before run is announced, type a line
    let effs = core.handle(Input::Line("typed before compaction starts".into()));
    assert!(has_notice(
        &effs,
        "compaction running; message queued for after it ends"
    ));
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "typed before compaction starts");
    assert!(core.held_steers().is_empty());

    // 3. /compact run announced
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "u_compact",
                "content": { "type": "text", "text": "/compact" },
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    let run_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_compact" } }
            }
        }
    })));
    // Must NOT emit steer
    assert!(
        !run_effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method.contains("steer"))),
        "no steer flushed into compaction run"
    );
    assert_eq!(core.local_queue().len(), 1);
    assert!(core.held_steers().is_empty());

    // 4. Compaction finishes
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": prompt_req_id,
        "result": { "stopReason": "end_turn" }
    })));

    let req = end_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send prompt after compaction ends");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(
        params["prompt"][0]["text"],
        "typed before compaction starts"
    );
}

#[test]
fn test_compact_buffered_reattach_with_subsequent_line_queues_no_steer() {
    let (mut core, _) = new_test_core();
    // Detach via idle
    core.handle(Input::Tick(Instant::now() + Duration::from_secs(3600)));
    assert!(core.is_detached());

    // Buffer /compact and then next line while detached
    core.handle(Input::Line("/compact".into()));
    core.handle(Input::Line("next line".into()));
    assert_eq!(core.queued_len(), 2);

    // Replay finishes
    let replay_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 2, "seq": 0 }
    })));

    // /compact was sent as prompt
    let req = replay_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send /compact prompt after replay done");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["prompt"][0]["text"], "/compact");
    let crid = core.prompt_sent().unwrap().crid.clone();
    let prompt_req_id = core.prompt_sent().unwrap().req_id;

    // "next line" must be in local_queue, NOT held_steers
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "next line");
    assert!(core.held_steers().is_empty());

    // Compaction run starts
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "u_c",
                "content": { "type": "text", "text": "/compact" },
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    let run_start_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_c" } }
            }
        }
    })));
    // Must NOT steer "next line"
    assert!(
        !run_start_effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method.contains("steer"))),
        "buffered next line must NOT be steered into compaction run"
    );

    // Compaction finishes
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": prompt_req_id,
        "result": { "stopReason": "end_turn" }
    })));

    let req2 = end_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
        .expect("should send next line prompt after compaction ends");
    let Effect::Request { params: p2, .. } = req2 else {
        panic!()
    };
    assert_eq!(p2["prompt"][0]["text"], "next line");
}

#[test]
fn test_help_command_includes_mcp() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/help".into()));
    let notice = effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(&n.text),
            _ => None,
        })
        .unwrap();
    assert!(notice.contains("/mcp"));
}

#[test]
fn test_mcp_list_idle_sends_request() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/list"))
        .expect("should send _honk/mcp/list request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["sessionId"], "test-session");
}

#[test]
fn test_mcp_list_during_active_run_sends_request_immediately() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_foreign" } }
            }
        }
    })));
    assert_eq!(*core.run_state(), RunState::Running("run_foreign".into()));

    let effs = core.handle(Input::Line("/mcp".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/list"))
        .expect("list should run immediately even during active run");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["sessionId"], "test-session");
}

#[test]
fn test_mcp_usage_missing_names() {
    let (mut core, _) = new_test_core();

    let effs = core.handle(Input::Line("/mcp enable".into()));
    assert!(has_notice(
        &effs,
        "usage: /mcp enable <name>... (append ! to confirm a server marked !, e.g. /mcp enable slack!)"
    ));

    let effs = core.handle(Input::Line("/mcp disable".into()));
    assert!(has_notice(&effs, "usage: /mcp disable <name>..."));

    let effs = core.handle(Input::Line("/mcp invalid".into()));
    assert!(has_notice(
        &effs,
        "unknown /mcp subcommand 'invalid'; use /mcp list, /mcp enable, or /mcp disable"
    ));
}

#[test]
fn test_mcp_list_subcommand() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp list".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/list"))
        .expect("should send _honk/mcp/list request for /mcp list");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["sessionId"], "test-session");
}

#[test]
fn test_mcp_list_with_args_usage() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp list x".into()));
    assert!(has_notice(&effs, "usage: /mcp list"));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/list"))
    );
}

#[test]
fn test_mcp_enable_idle_sends_enable() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp enable slack-ro".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
        .expect("should send _honk/mcp/enable request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["sessionId"], "test-session");
    assert_eq!(params["names"], json!(["slack-ro"]));
    assert_eq!(params["confirm"], json!([]));

    let effs = core.handle(Input::Line("/mcp enable a b".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
        .expect("should send _honk/mcp/enable request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["names"], json!(["a", "b"]));
    assert_eq!(params["confirm"], json!([]));
}

#[test]
fn test_mcp_enable_mixed_per_name_confirm() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp enable a b!".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
        .expect("should send _honk/mcp/enable request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["names"], json!(["a", "b"]));
    assert_eq!(params["confirm"], json!(["b"]));

    let effs2 = core.handle(Input::Line("/mcp enable slack! pagerduty!".into()));
    let req2 = effs2
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
        .expect("should send _honk/mcp/enable request");
    let Effect::Request {
        params: params2, ..
    } = req2
    else {
        panic!()
    };
    assert_eq!(params2["names"], json!(["slack", "pagerduty"]));
    assert_eq!(params2["confirm"], json!(["slack", "pagerduty"]));
}

#[test]
fn test_mcp_enable_empty_token_usage() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp enable !".into()));
    assert!(has_notice(
        &effs,
        "usage: /mcp enable <name>... (append ! to confirm a server marked !, e.g. /mcp enable slack!)"
    ));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
    );

    let effs2 = core.handle(Input::Line("/mcp enable a ! b".into()));
    assert!(has_notice(
        &effs2,
        "usage: /mcp enable <name>... (append ! to confirm a server marked !, e.g. /mcp enable slack!)"
    ));
    assert!(
        !effs2
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
    );
}

#[test]
fn test_mcp_hidden_aliases_dispatch() {
    let (mut core, _) = new_test_core();

    // alias `on` plain
    let effs = core.handle(Input::Line("/mcp on slack-ro".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
        .unwrap();
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["names"], json!(["slack-ro"]));
    assert_eq!(params["confirm"], json!([]));

    // alias `on` with per-name trailing !
    let effs = core.handle(Input::Line("/mcp on a b!".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
        .unwrap();
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["names"], json!(["a", "b"]));
    assert_eq!(params["confirm"], json!(["b"]));

    // alias `on!` confirms all, stripping any trailing !
    let effs = core.handle(Input::Line("/mcp on! slack".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
        .unwrap();
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["names"], json!(["slack"]));
    assert_eq!(params["confirm"], json!(["slack"]));

    let effs = core.handle(Input::Line("/mcp on! a b!".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
        .unwrap();
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["names"], json!(["a", "b"]));
    assert_eq!(params["confirm"], json!(["a", "b"]));

    // alias `off`
    let effs = core.handle(Input::Line("/mcp off slack-ro".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/disable"))
        .unwrap();
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["names"], json!(["slack-ro"]));
}

#[test]
fn test_mcp_unknown_subcommand() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp bogus".into()));
    assert!(has_notice(
        &effs,
        "unknown /mcp subcommand 'bogus'; use /mcp list, /mcp enable, or /mcp disable"
    ));
}

#[test]
fn test_mcp_disable_idle_sends_disable() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp disable slack-ro".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/disable"))
        .expect("should send _honk/mcp/disable request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["sessionId"], "test-session");
    assert_eq!(params["names"], json!(["slack-ro"]));
}

#[test]
fn test_mcp_enable_queued_during_own_run() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("run something".into()));
    let prompt_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/prompt" => Some(*id),
            _ => None,
        })
        .unwrap();

    let crid = core.prompt_sent().unwrap().crid.clone();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));
    assert_eq!(*core.run_state(), RunState::Running("run_1".into()));

    // Queue /mcp enable slack-ro
    let effs = core.handle(Input::Line("/mcp enable slack-ro".into()));
    assert!(has_notice(&effs, "queued: /mcp enable slack-ro"));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
    );
    assert_eq!(core.local_queue()[0].0, "/mcp enable slack-ro");

    // End run
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": prompt_req_id,
        "result": { "stopReason": "end_turn" }
    })));

    let req = end_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/enable"))
        .expect("should send queued _honk/mcp/enable request after turn ends");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["names"], json!(["slack-ro"]));
    assert_eq!(params["confirm"], json!([]));
}

#[test]
fn test_mcp_disable_queued_during_foreign_run() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_foreign" } }
            }
        }
    })));

    let effs = core.handle(Input::Line("/mcp disable slack-ro".into()));
    assert!(has_notice(&effs, "queued: /mcp disable slack-ro"));
    assert_eq!(core.local_queue()[0].0, "/mcp disable slack-ro");

    // Turn ends
    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));

    let req = end_effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/disable"))
        .expect("should send queued _honk/mcp/disable request after turn ends");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["names"], json!(["slack-ro"]));
}

#[test]
fn test_queued_mcp_with_prompt_behind_it_dispatches_then_prompt_follows() {
    let (mut core, _) = new_test_core();
    let running = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": {
            "sessionUpdate": "session_info_update",
            "_meta": { "goose": { "activeRunId": "run_foreign" } }
        } }
    });
    core.handle(Input::Frame(running));
    core.handle(Input::Line("/mcp enable slack-ro".into()));
    core.handle(Input::Line("do the thing".into()));
    assert_eq!(core.local_queue().len(), 2);

    let end_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": {
            "sessionUpdate": "session_info_update",
            "_meta": { "goose": { "activeRunId": null } }
        } }
    })));
    let mcp_id = end_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/enable" => Some(*id),
            _ => None,
        })
        .expect("queued /mcp enable must dispatch even with a prompt queued behind it");
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "do the thing");

    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": mcp_id,
        "result": { "results": [{ "name": "slack-ro", "ok": true, "changed": true }], "enabled": ["slack-ro"] }
    })));
    assert!(
        effs.iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt")),
        "prompt queued behind the /mcp command should be sent once it completes"
    );
}

#[test]
fn test_mcp_disable_strips_trailing_bang() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp disable slack! figma".into()));
    let Some(Effect::Request { params, .. }) = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/disable"))
    else {
        panic!("should send _honk/mcp/disable request")
    };
    assert_eq!(params["names"], json!(["slack", "figma"]));

    let effs = core.handle(Input::Line("/mcp disable !".into()));
    assert!(has_notice(&effs, "usage: /mcp disable <name>"));
}

#[test]
fn test_drop_command_clears_queued_mcp() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_foreign" } }
            }
        }
    })));

    core.handle(Input::Line("/mcp enable slack-ro".into()));
    assert_eq!(core.local_queue().len(), 1);

    let effs = core.handle(Input::Line("/drop".into()));
    assert!(has_notice(&effs, "dropped 1 queued message(s)"));
    assert_eq!(core.local_queue().len(), 0);
}

#[test]
fn test_mcp_list_response_rendering() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "servers": [
                { "name": "slack", "enabled": false, "supported": true, "confirm": true },
                { "name": "slack-ro", "enabled": true, "supported": true, "confirm": false },
                { "name": "tec", "enabled": false, "supported": true, "confirm": false, "source": "project:opencode.json" },
                { "name": "other-conflict", "enabled": false, "supported": true, "confirm": false, "conflict": true },
                { "name": "datadog", "enabled": false, "supported": false, "reason": "remote MCP servers not supported yet", "confirm": false }
            ],
            "other": [
                { "key": "developer" },
                { "key": "analyze" }
            ]
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));
    let notice = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(&n.text),
            _ => None,
        })
        .expect("should emit notice with list block");

    assert!(notice.contains("off slack !"));
    assert!(notice.contains("on slack-ro"));
    assert!(notice.contains("off tec (project)"));
    assert!(notice.contains("off other-conflict (conflict)"));
    assert!(notice.contains("n/a datadog — remote MCP servers not supported yet"));
    assert!(notice.contains("other: developer, analyze"));
    assert!(notice.contains(
        "/mcp enable <name> · /mcp enable <name>! for servers marked ! · /mcp disable <name>"
    ));
    assert_eq!(core.mcp_enabled(), &["slack-ro"]);
}

#[test]
fn test_mcp_enable_response_rendering() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp enable slack-ro".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/enable" => Some(*id),
            _ => None,
        })
        .unwrap();

    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "results": [
                { "name": "slack-ro", "ok": true, "changed": true },
                { "name": "slack", "ok": true, "replaced": "slack-ro", "changed": true },
                { "name": "broken", "ok": false, "error": "failed to start", "changed": false }
            ],
            "servers": [
                { "name": "slack", "enabled": true, "supported": true, "confirm": true }
            ],
            "other": []
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));
    assert!(has_notice(&resp_effs, "mcp: slack-ro on"));
    assert!(has_notice(&resp_effs, "mcp: slack on (replaced slack-ro)"));
    assert!(has_notice(
        &resp_effs,
        "mcp: broken failed: failed to start"
    ));
    assert_eq!(core.mcp_enabled(), &["slack"]);
}

#[test]
fn test_mcp_disable_response_rendering() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp disable slack".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/disable" => Some(*id),
            _ => None,
        })
        .unwrap();

    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "results": [
                { "name": "slack", "ok": true, "changed": true },
                { "name": "already-off", "ok": true, "note": "already off", "changed": false },
                { "name": "failed-srv", "ok": false, "error": "permission denied", "changed": false }
            ],
            "servers": [],
            "other": []
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));
    assert!(has_notice(&resp_effs, "mcp: slack off"));
    assert!(has_notice(&resp_effs, "mcp: already-off off (already off)"));
    assert!(has_notice(
        &resp_effs,
        "mcp: failed-srv failed: permission denied"
    ));
    assert_eq!(core.mcp_enabled(), &[] as &[String]);
}

#[test]
fn test_mcp_error_verbatim_notice() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/mcp enable slack".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/enable" => Some(*id),
            _ => None,
        })
        .unwrap();

    let err_msg = "'slack' can write; use /mcp enable slack! to confirm (or /mcp enable slack-ro for read-only)";
    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {
            "code": -32602,
            "message": err_msg
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));
    let notice = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) if n.text.contains(err_msg) => Some(n),
            _ => None,
        })
        .expect("should emit verbatim error notice");
    assert_eq!(notice.kind, NoticeKind::Error);
}

#[test]
fn test_mcp_catalog_unconfigured_stops_auto_refresh() {
    let (mut core, _) = new_test_core();

    // Initial attach or background refresh
    let req = core
        .auto_refresh_mcp()
        .expect("should trigger auto-refresh");
    let Effect::Request { id: req_id, .. } = req else {
        panic!()
    };

    // Honkd responds with -32601 (not configured)
    let resp_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {
            "code": -32601,
            "message": "MCP catalog not configured (honkd --mcp-catalog)"
        }
    })));
    // Must NOT spam notice on auto-refresh error
    assert!(!has_notice(&resp_effs, "MCP catalog not configured"));

    // Future auto-refresh returns None (stops auto-refreshing)
    assert!(core.auto_refresh_mcp().is_none());

    // Explicit /mcp still sends request and shows error notice
    let explicit_effs = core.handle(Input::Line("/mcp".into()));
    let explicit_req_id = explicit_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/list" => Some(*id),
            _ => None,
        })
        .expect("explicit /mcp should still send request");

    let explicit_resp_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": explicit_req_id,
        "error": {
            "code": -32601,
            "message": "MCP catalog not configured (honkd --mcp-catalog)"
        }
    })));
    assert!(has_notice(
        &explicit_resp_effs,
        "MCP catalog not configured (honkd --mcp-catalog)"
    ));
}

#[test]
fn test_mcp_changed_notification() {
    let (mut core, _) = new_test_core();

    // From other client with change summary
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/mcp_changed",
        "params": {
            "sessionId": "test-session",
            "enabled": ["slack-ro", "atlassian"],
            "change": "enabled slack-ro",
            "origin": "other"
        }
    })));
    assert!(has_notice(
        &effs,
        "mcp: enabled slack-ro (by another client)"
    ));
    assert_eq!(core.mcp_enabled(), &["atlassian", "slack-ro"]);

    // From you: no extra notice
    let effs2 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/mcp_changed",
        "params": {
            "sessionId": "test-session",
            "enabled": ["atlassian"],
            "change": "disabled slack-ro",
            "origin": "you"
        }
    })));
    assert!(!has_notice(&effs2, "another client"));
    assert_eq!(core.mcp_enabled(), &["atlassian"]);

    // Raw change without enabled array triggers re-list
    let effs3 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/mcp_changed",
        "params": {
            "sessionId": "test-session",
            "origin": "other"
        }
    })));
    assert!(
        effs3
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/mcp/list"))
    );
}

#[test]
fn test_mcp_changed_notification_agent_origin() {
    let (mut core, _) = new_test_core();

    // 1. From agent with reason
    let effs1 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/mcp_changed",
        "params": {
            "sessionId": "test-session",
            "enabled": ["slack", "atlassian"],
            "change": "enabled slack",
            "origin": "agent",
            "reason": "needed for channel query"
        }
    })));
    assert!(has_notice(
        &effs1,
        "mcp: enabled slack (by the agent: needed for channel query)"
    ));
    assert_eq!(core.mcp_enabled(), &["atlassian", "slack"]);

    // 2. From agent without reason
    let effs2 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/mcp_changed",
        "params": {
            "sessionId": "test-session",
            "enabled": ["atlassian"],
            "change": "disabled slack",
            "origin": "agent"
        }
    })));
    assert!(has_notice(&effs2, "mcp: disabled slack (by the agent)"));
    assert_eq!(core.mcp_enabled(), &["atlassian"]);

    // 3. From agent with empty reason
    let effs3 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/mcp_changed",
        "params": {
            "sessionId": "test-session",
            "enabled": ["atlassian", "slack-ro"],
            "change": "enabled slack-ro",
            "origin": "agent",
            "reason": ""
        }
    })));
    assert!(has_notice(&effs3, "mcp: enabled slack-ro (by the agent)"));
    assert_eq!(core.mcp_enabled(), &["atlassian", "slack-ro"]);
}

#[test]
fn test_mcp_disconnect_drains_mutations_with_notice_and_list_silently() {
    let (mut core, _) = new_test_core();

    // 1. In-flight list request is drained silently on disconnect
    core.handle(Input::Line("/mcp".into()));
    assert!(!core.has_pending_mcp_mutation());
    let effs = core.handle(Input::Disconnected);
    assert!(!has_notice(
        &effs,
        "mcp: change may or may not have applied"
    ));

    // Reconnect and finish replay
    core.handle(Input::Connected);
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": {
            "sessionId": "test-session",
            "epoch": 2,
            "seq": 0
        }
    })));

    // 2. In-flight enable mutation emits warning notice on disconnect
    core.handle(Input::Line("/mcp enable slack-ro".into()));
    assert!(core.has_pending_mcp_mutation());
    let effs = core.handle(Input::Disconnected);
    assert!(has_notice(
        &effs,
        "mcp: change may or may not have applied; run /mcp to check"
    ));
    assert!(!core.has_pending_mcp_mutation());
}

#[test]
fn test_mcp_available_resets_on_connected() {
    let (mut core, _) = new_test_core();

    // Trigger an MCP list request
    let effs = core.handle(Input::Line("/mcp".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    // Honkd responds with -32601 method not found (catalog not configured or old honkd)
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": { "code": -32601, "message": "Method not found" }
    })));

    // auto_refresh_mcp returns None because mcp_available is false
    assert!(core.auto_refresh_mcp().is_none());

    // On reconnect, mcp_available must be reset to true
    core.handle(Input::Connected);
    assert!(core.auto_refresh_mcp().is_some());
}

#[test]
fn test_mcp_queued_busy_requeues_bounded() {
    let (mut core, _) = new_test_core();

    // Active run
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    // Queue /mcp enable slack-ro
    core.handle(Input::Line("/mcp enable slack-ro".into()));
    assert_eq!(core.local_queue().len(), 1);

    // Run 1 ends -> queued /mcp enable slack-ro dispatched
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let enable_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/enable" => Some(*id),
            _ => None,
        })
        .expect("should dispatch queued enable request");

    // Honkd returns -32002 session is busy (Attempt 1 fails -> requeue 1)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": enable_req_id,
        "error": { "code": -32002, "message": "session is busy; try after this turn" }
    })));
    // Should NOT show error notice; should be re-queued in local_queue
    assert!(!has_notice(&effs, "session is busy"));
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "/mcp enable slack-ro");

    // Run 2 ends -> dispatched again (Attempt 2)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let enable_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/enable" => Some(*id),
            _ => None,
        })
        .unwrap();

    // Honkd returns -32002 again (Attempt 2 fails -> requeue 2)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": enable_req_id,
        "error": { "code": -32002, "message": "session is busy; try after this turn" }
    })));
    assert!(!has_notice(&effs, "session is busy"));
    assert_eq!(core.local_queue().len(), 1);

    // Run 3 ends -> dispatched again (Attempt 3)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let enable_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/enable" => Some(*id),
            _ => None,
        })
        .unwrap();

    // Honkd returns -32002 again (Attempt 3 fails -> requeue 3)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": enable_req_id,
        "error": { "code": -32002, "message": "session is busy; try after this turn" }
    })));
    assert!(!has_notice(&effs, "session is busy"));
    assert_eq!(core.local_queue().len(), 1);

    // Run 4 ends -> dispatched again (Attempt 4)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let enable_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/mcp/enable" => Some(*id),
            _ => None,
        })
        .unwrap();

    // Honkd returns -32002 again (Attempt 4 exceeds 3 requeues limit -> show error)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": enable_req_id,
        "error": { "code": -32002, "message": "session is busy; try after this turn" }
    })));
    assert!(has_notice(&effs, "session is busy; try after this turn"));
    assert_eq!(core.local_queue().len(), 0);
}

#[test]
fn test_model_parsed_from_load_result_no_notice() {
    let now = Instant::now();
    let opts = ChatOpts::default();
    let mut core = ChatCore::new("test-session".into(), opts, now);

    let (load_id, _, _) = core.attach_request();

    let load_reply = json!({
        "jsonrpc": "2.0",
        "id": load_id,
        "result": {
            "title": "My Goose Session",
            "configOptions": [
                {
                    "id": "provider",
                    "name": "Provider",
                    "type": "select",
                    "currentValue": "gcp_vertex_ai",
                    "options": [{"value": "gcp_vertex_ai", "name": "Google Cloud Vertex AI"}]
                },
                {
                    "id": "model",
                    "name": "Model",
                    "type": "select",
                    "currentValue": "claude-opus-5-5",
                    "options": [
                        {"value": "claude-opus-5-5", "name": "Claude Opus 5.5"},
                        {"value": "claude-sonnet-4-6", "name": "Claude Sonnet 4.6"}
                    ]
                }
            ]
        }
    });

    let effs = core.handle(Input::Frame(load_reply));
    assert_eq!(core.model(), Some("claude-opus-5-5"));
    assert_eq!(core.provider(), Some("gcp_vertex_ai"));
    assert_eq!(
        core.known_model_ids(),
        &[
            "claude-opus-5-5".to_string(),
            "claude-sonnet-4-6".to_string()
        ]
    );
    // No notice emitted on load
    assert!(!effs.iter().any(|e| matches!(e, Effect::Notice(_))));
}

#[test]
fn test_model_config_option_update_during_replay_no_notice() {
    let now = Instant::now();
    let opts = ChatOpts::default();
    let mut core = ChatCore::new("test-session".into(), opts, now);
    assert!(core.is_replaying());

    let frame = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": [
                    {
                        "id": "model",
                        "currentValue": "claude-opus-5-5",
                        "options": [{"value": "claude-opus-5-5"}]
                    }
                ]
            }
        }
    });

    let effs = core.handle(Input::Frame(frame));
    assert_eq!(core.model(), Some("claude-opus-5-5"));
    assert!(!effs.iter().any(|e| matches!(e, Effect::Notice(_))));

    // Second update during replay also has no notice
    let frame2 = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": [
                    {
                        "id": "model",
                        "currentValue": "claude-sonnet-4-6",
                        "options": [{"value": "claude-sonnet-4-6"}]
                    }
                ]
            }
        }
    });

    let effs2 = core.handle(Input::Frame(frame2));
    assert_eq!(core.model(), Some("claude-sonnet-4-6"));
    assert!(!effs2.iter().any(|e| matches!(e, Effect::Notice(_))));
}

#[test]
fn test_model_config_option_update_live_notice() {
    let now = Instant::now();
    let opts = ChatOpts::default();
    let mut core = ChatCore::new("test-session".into(), opts, now);

    // End replay
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 1, "seq": 0 }
    })));
    assert!(!core.is_replaying());

    // Initial model learned live when previous was None -> no notice
    let frame1 = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": [
                    {
                        "id": "model",
                        "currentValue": "claude-opus-5-5",
                        "options": [{"value": "claude-opus-5-5"}]
                    }
                ]
            }
        }
    });
    let effs1 = core.handle(Input::Frame(frame1));
    assert_eq!(core.model(), Some("claude-opus-5-5"));
    assert!(!effs1.iter().any(|e| matches!(e, Effect::Notice(_))));

    // Model changes live from claude-opus-5-5 to claude-sonnet-4-6 -> notice
    let frame2 = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": [
                    {
                        "id": "model",
                        "currentValue": "claude-sonnet-4-6",
                        "options": [{"value": "claude-opus-5-5"}, {"value": "claude-sonnet-4-6"}]
                    }
                ]
            }
        }
    });
    let effs2 = core.handle(Input::Frame(frame2));
    assert_eq!(core.model(), Some("claude-sonnet-4-6"));
    let notice = effs2
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice on live model change");
    assert_eq!(notice.kind, NoticeKind::Info);
    assert_eq!(notice.text, "model: claude-opus-5-5 → claude-sonnet-4-6");

    // Same model received again live -> no notice
    let frame3 = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": [
                    {
                        "id": "model",
                        "currentValue": "claude-sonnet-4-6",
                        "options": [{"value": "claude-opus-5-5"}, {"value": "claude-sonnet-4-6"}]
                    }
                ]
            }
        }
    });
    let effs3 = core.handle(Input::Frame(frame3));
    assert!(!effs3.iter().any(|e| matches!(e, Effect::Notice(_))));
}

#[test]
fn test_help_command_includes_model() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/help".into()));
    let notice = effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(&n.text),
            _ => None,
        })
        .unwrap();
    assert!(notice.contains("/model [id]"));
}

#[test]
fn test_model_command_bare_requests_list() {
    let (mut core, _) = new_test_core();

    let effs = core.handle(Input::Line("/model".into()));
    let (req_id, method, params) = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, params } => Some((*id, method.clone(), params.clone())),
            _ => None,
        })
        .expect("expected Effect::Request for bare /model");
    assert_eq!(method, "_honk/model/list");
    assert_eq!(params["sessionId"], "test-session");

    // Success response with models and warning
    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "provider": "gcp_vertex_ai",
            "current": "claude-opus-5-5",
            "warning": "stale models file",
            "models": [
                { "id": "claude-opus-5-5", "name": "Claude Opus 5.5", "source": "configured" },
                { "id": "gemini-3.8-flash", "name": "gemini-3.8-flash", "source": "goose" }
            ]
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));

    // 1. Warning notice emitted
    let warning_notice = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) if n.kind == NoticeKind::Warning => Some(n),
            _ => None,
        })
        .expect("expected warning notice");
    assert_eq!(warning_notice.text, "stale models file");

    // 2. Effect::ModelList emitted
    let model_list = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::ModelList {
                provider,
                current,
                models,
                warning,
            } => Some((
                provider.clone(),
                current.clone(),
                models.clone(),
                warning.clone(),
            )),
            _ => None,
        })
        .expect("expected Effect::ModelList");
    assert_eq!(model_list.0, Some("gcp_vertex_ai".to_string()));
    assert_eq!(model_list.1, Some("claude-opus-5-5".to_string()));
    assert_eq!(model_list.2.len(), 2);
    assert_eq!(model_list.2[0].id, "claude-opus-5-5");
    assert_eq!(model_list.2[0].name, "Claude Opus 5.5");
    assert_eq!(model_list.2[0].source, "configured");
    assert_eq!(model_list.3, Some("stale models file".to_string()));

    // 3. ChatCore's known_model_ids refreshed
    // Now /model gemini-3.8-flash shouldn't emit "not in goose's model list" warning
    let set_effs = core.handle(Input::Line("/model gemini-3.8-flash".into()));
    assert!(
        !set_effs
            .iter()
            .any(|e| matches!(e, Effect::Notice(n) if n.kind == NoticeKind::Warning))
    );
}

#[test]
fn test_model_command_list_error_emits_error_notice() {
    let (mut core, _) = new_test_core();

    let effs = core.handle(Input::Line("/model".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .expect("expected Effect::Request");

    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {
            "code": -32601,
            "message": "Method not found"
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));
    let error_notice = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) if n.kind == NoticeKind::Error => Some(n),
            _ => None,
        })
        .expect("expected error notice");
    assert_eq!(error_notice.text, "Method not found");
}

#[test]
fn test_model_command_idle_sends_request() {
    let (mut core, _) = new_test_core();
    core.set_config_options(&json!([
        {
            "id": "model",
            "currentValue": "claude-sonnet-4-6",
            "options": [{"value": "claude-opus-5-5"}, {"value": "claude-sonnet-4-6"}]
        }
    ]));

    let effs = core.handle(Input::Line("/model claude-opus-5-5".into()));
    let req = effs
        .iter()
        .find(|e| {
            matches!(
                e,
                Effect::Request { method, .. } if method == "session/set_config_option"
            )
        })
        .expect("should send session/set_config_option request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["sessionId"], "test-session");
    assert_eq!(params["configId"], "model");
    assert_eq!(params["value"], "claude-opus-5-5");

    // Known model should not produce a warning
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Notice(n) if n.kind == NoticeKind::Warning))
    );
}

#[test]
fn test_model_command_unknown_id_sends_request_and_warning() {
    let (mut core, _) = new_test_core();
    core.set_config_options(&json!([
        {
            "id": "model",
            "currentValue": "claude-opus-5-5",
            "options": [{"value": "claude-opus-5-5"}]
        }
    ]));

    let effs = core.handle(Input::Line("/model gemini-3.8-flash".into()));
    // Should still send request
    let req = effs
        .iter()
        .find(|e| {
            matches!(
                e,
                Effect::Request { method, .. } if method == "session/set_config_option"
            )
        })
        .expect("should send session/set_config_option request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["value"], "gemini-3.8-flash");

    // Should produce warning notice
    let warning = effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) if n.kind == NoticeKind::Warning => Some(n),
            _ => None,
        })
        .expect("expected warning for unknown model");
    assert_eq!(
        warning.text,
        "gemini-3.8-flash is not in the model list; goose does not check it, a wrong id fails at the next turn"
    );
}

#[test]
fn test_model_command_queued_during_turn_and_flushed_at_turn_end() {
    let (mut core, _) = new_test_core();

    // Active run running
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    let effs = core.handle(Input::Line("/model claude-opus-5-5".into()));
    assert!(!effs.iter().any(|e| matches!(e, Effect::Request { .. })));
    let notice = effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected queued notice");
    assert_eq!(notice.text, "queued: /model claude-opus-5-5");
    assert_eq!(core.local_queue().len(), 1);

    // Run ends -> queued /model claude-opus-5-5 dispatched
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));

    let req = effs
        .iter()
        .find(|e| {
            matches!(
                e,
                Effect::Request { method, .. } if method == "session/set_config_option"
            )
        })
        .expect("should dispatch queued model request on run end");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["value"], "claude-opus-5-5");
}

#[test]
fn test_model_command_busy_32002_requeues_bounded() {
    let (mut core, _) = new_test_core();

    // Active run
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    // Queue /model claude-opus-5-5
    core.handle(Input::Line("/model claude-opus-5-5".into()));
    assert_eq!(core.local_queue().len(), 1);

    // Run 1 ends -> queued /model claude-opus-5-5 dispatched (Attempt 1)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let model_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .expect("should dispatch queued model request");

    // Honkd returns -32002 session is busy (Attempt 1 fails -> requeue 1)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": model_req_id,
        "error": {
            "code": -32002,
            "message": "session is busy; try after this turn",
            "data": { "honk": "busy" }
        }
    })));
    assert!(!has_notice(&effs, "session is busy"));
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "/model claude-opus-5-5");

    // Run 2 ends -> dispatched again (Attempt 2)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let model_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Honkd returns -32002 again (Attempt 2 fails -> requeue 2)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": model_req_id,
        "error": {
            "code": -32002,
            "message": "session is busy; try after this turn",
            "data": { "honk": "busy" }
        }
    })));
    assert!(!has_notice(&effs, "session is busy"));
    assert_eq!(core.local_queue().len(), 1);

    // Run 3 ends -> dispatched again (Attempt 3)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let model_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Honkd returns -32002 again (Attempt 3 fails -> requeue 3)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": model_req_id,
        "error": {
            "code": -32002,
            "message": "session is busy; try after this turn",
            "data": { "honk": "busy" }
        }
    })));
    assert!(!has_notice(&effs, "session is busy"));
    assert_eq!(core.local_queue().len(), 1);

    // Run 4 ends -> dispatched again (Attempt 4)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let model_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Honkd returns -32002 again (Attempt 4 exceeds 3 requeues limit -> show error)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": model_req_id,
        "error": {
            "code": -32002,
            "message": "session is busy; try after this turn",
            "data": { "honk": "busy" }
        }
    })));
    assert!(has_notice(&effs, "session is busy; try after this turn"));
    assert_eq!(core.local_queue().len(), 0);
}

#[test]
fn test_model_command_success_updates_state_and_records_recent() {
    let (mut core, _) = new_test_core();

    // End replay
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "sessionId": "test-session", "epoch": 1, "seq": 0 }
    })));

    // Initial model is claude-sonnet-4-6
    core.set_config_options(&json!([
        {
            "id": "model",
            "currentValue": "claude-sonnet-4-6",
            "options": [{"value": "claude-opus-5-5"}, {"value": "claude-sonnet-4-6"}]
        }
    ]));
    assert_eq!(core.model(), Some("claude-sonnet-4-6"));

    // Send /model claude-opus-5-5
    let effs = core.handle(Input::Line("/model claude-opus-5-5".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Response arrives with updated configOptions
    let reply_frame = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "configOptions": [
                {
                    "id": "model",
                    "currentValue": "claude-opus-5-5",
                    "options": [{"value": "claude-opus-5-5"}, {"value": "claude-sonnet-4-6"}]
                }
            ]
        }
    });

    let effs = core.handle(Input::Frame(reply_frame));
    assert_eq!(core.model(), Some("claude-opus-5-5"));

    // Single notice emitted: model: claude-sonnet-4-6 → claude-opus-5-5
    let notice = effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice on model change");
    assert_eq!(notice.text, "model: claude-sonnet-4-6 → claude-opus-5-5");

    // Effect::RecordRecentModel emitted
    assert!(
        effs.iter()
            .any(|e| matches!(e, Effect::RecordRecentModel(m) if m == "claude-opus-5-5"))
    );

    // Subsequent live config_option_update notification does NOT emit double notice
    let notif_frame = json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": [
                    {
                        "id": "model",
                        "currentValue": "claude-opus-5-5",
                        "options": [{"value": "claude-opus-5-5"}, {"value": "claude-sonnet-4-6"}]
                    }
                ]
            }
        }
    });
    let effs = core.handle(Input::Frame(notif_frame));
    assert!(!effs.iter().any(|e| matches!(e, Effect::Notice(_))));
}

#[test]
fn test_two_quick_model_commands_serialized() {
    let (mut core, _) = new_test_core();
    core.set_config_options(&json!([
        {
            "id": "model",
            "currentValue": "model-0",
            "options": [{"value": "model-a"}, {"value": "model-b"}]
        }
    ]));

    // First command sent immediately
    let effs1 = core.handle(Input::Line("/model model-a".into()));
    let req_id_a = effs1
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .expect("first /model should send request");

    // Second command typed while first is pending -> queued
    let effs2 = core.handle(Input::Line("/model model-b".into()));
    assert!(!effs2.iter().any(|e| matches!(e, Effect::Request { .. })));
    let notice = effs2
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("second /model should be queued");
    assert_eq!(notice.text, "queued: /model model-b");
    assert_eq!(core.local_queue().len(), 1);

    // Reply for first model arrives -> success, second model popped and dispatched
    let effs3 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id_a,
        "result": {
            "configOptions": [
                {
                    "id": "model",
                    "currentValue": "model-a",
                    "options": [{"value": "model-a"}, {"value": "model-b"}]
                }
            ]
        }
    })));

    let req_id_b = effs3
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .expect("queued /model model-b should be dispatched after first completes");
    assert_ne!(req_id_a, req_id_b);
}

#[test]
fn test_model_command_error_emits_error_notice() {
    let (mut core, _) = new_test_core();

    let effs = core.handle(Input::Line("/model bad-model".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    let error_reply = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": { "code": -32000, "message": "unknown model `bad-model`" }
    });

    let effs = core.handle(Input::Frame(error_reply));
    let notice = effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected error notice");
    assert_eq!(notice.kind, NoticeKind::Error);
    assert_eq!(notice.text, "unknown model `bad-model`");

    // Also sends silent _honk/model/list
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, .. } if method == "_honk/model/list"
    )));
}

#[test]
fn test_update_model_state_does_not_wipe_configured_models() {
    let (mut core, _) = new_test_core();

    // 1. Core receives _honk/model/list reply with configured models
    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "current": "claude-opus-5-5",
            "models": [
                {"id": "claude-opus-5-5", "name": "Claude Opus 5.5", "source": "configured"},
                {"id": "claude-fable-5-2", "name": "Claude Fable 5.2", "source": "configured"},
            ]
        }
    })));

    assert!(
        core.known_model_ids()
            .contains(&"claude-fable-5-2".to_string())
    );

    // 2. Later, a config_option_update arrives from goose containing only goose's stale options
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": [
                    {
                        "id": "model",
                        "currentValue": "claude-opus-5-5",
                        "options": [
                            {"value": "claude-sonnet-4-6"}
                        ]
                    }
                ]
            }
        }
    })));

    // 3. Known models should be the UNION, so claude-fable-5-2 is NOT wiped
    assert!(
        core.known_model_ids()
            .contains(&"claude-opus-5-5".to_string())
    );
    assert!(
        core.known_model_ids()
            .contains(&"claude-fable-5-2".to_string())
    );
    assert!(
        core.known_model_ids()
            .contains(&"claude-sonnet-4-6".to_string())
    );

    // 4. Switching to claude-fable-5-2 does NOT warn
    let set_effs = core.handle(Input::Line("/model claude-fable-5-2".into()));
    assert!(
        !set_effs
            .iter()
            .any(|e| matches!(e, Effect::Notice(n) if n.kind == NoticeKind::Warning))
    );
}

#[test]
fn test_attach_success_sends_silent_model_list() {
    let now = Instant::now();
    let opts = ChatOpts::default();
    let mut core = ChatCore::new("test-session".into(), opts, now);

    let (load_id, _, _) = core.attach_request();

    let load_reply = json!({
        "jsonrpc": "2.0",
        "id": load_id,
        "result": {
            "title": "My Session",
            "configOptions": [
                {
                    "id": "model",
                    "currentValue": "old-model",
                    "options": [{"value": "old-model"}]
                }
            ]
        }
    });

    let effs = core.handle(Input::Frame(load_reply));
    assert!(effs.iter().any(|e| matches!(e, Effect::Attached { .. })));

    // Emits silent _honk/model/list request
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .expect("attach should send silent _honk/model/list request");

    // Reply to silent list arrives
    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "current": "new-model",
            "models": [
                {"id": "new-model", "name": "New Model", "source": "configured"}
            ]
        }
    })));

    // Silent reply should NOT emit ModelList effect and NOT emit any notice
    assert!(
        !reply_effs
            .iter()
            .any(|e| matches!(e, Effect::ModelList { .. }))
    );
    assert!(!reply_effs.iter().any(|e| matches!(e, Effect::Notice(_))));

    // But should update current model and known_models
    assert_eq!(core.model(), Some("new-model"));
    assert!(core.known_model_ids().contains(&"new-model".to_string()));
}

#[test]
fn test_attach_silent_model_list_ignores_error_silently() {
    let now = Instant::now();
    let opts = ChatOpts::default();
    let mut core = ChatCore::new("test-session".into(), opts, now);

    let (load_id, _, _) = core.attach_request();
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": load_id,
        "result": { "title": "My Session" }
    })));

    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .expect("attach should send silent _honk/model/list request");

    // Reply is error (-32601)
    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "error": { "code": -32601, "message": "Method not found" }
    })));

    // Should ignore error silently: no notices emitted
    assert!(!reply_effs.iter().any(|e| matches!(e, Effect::Notice(_))));
}

#[test]
fn test_on_session_new_sends_silent_model_list() {
    let now = Instant::now();
    let opts = ChatOpts::default();
    let mut core = ChatCore::new("test-session".into(), opts, now);

    let effs = core.on_session_new(&json!({
        "sessionId": "test-session",
        "configOptions": [
            {
                "id": "model",
                "currentValue": "claude-opus-5-5",
                "options": [{"value": "claude-opus-5-5"}]
            }
        ]
    }));

    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, .. } if method == "_honk/model/list"
    )));
}

#[test]
fn test_prompt_submitted_while_model_set_inflight_is_queued_and_flushed() {
    let (mut core, _) = new_test_core();

    // 1. Submit /model switch
    let effs = core.handle(Input::Line("/model claude-opus-5-5".into()));
    let model_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .expect("should send set_config_option");

    assert!(core.has_pending_model_mutation());

    // 2. While switch is in-flight, user submits a prompt
    let prompt_effs = core.handle(Input::Line("hello while model switching".into()));

    // Prompt must NOT be sent immediately!
    assert!(!prompt_effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, .. } if method == "session/prompt"
    )));
    // Must emit notice that it is queued until switch completes
    assert!(prompt_effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.text == "queued until the model switch completes"
    )));
    assert_eq!(core.local_queue().len(), 1);

    // 3. Model switch reply arrives
    let set_reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": model_req_id,
        "result": {
            "configOptions": [
                {
                    "id": "model",
                    "currentValue": "claude-opus-5-5",
                    "options": [{"value": "claude-opus-5-5"}]
                }
            ]
        }
    })));

    // Prompt is flushed!
    let prompt_req = set_reply_effs
        .iter()
        .find(|e| {
            matches!(
                e,
                Effect::Request { method, .. } if method == "session/prompt"
            )
        })
        .expect("queued prompt should be flushed after model switch completes");
    let Effect::Request { params, .. } = prompt_req else {
        panic!()
    };
    let prompt_text = params
        .pointer("/prompt/0/text")
        .and_then(serde_json::Value::as_str)
        .unwrap();
    assert_eq!(prompt_text, "hello while model switching");
}

#[test]
fn test_model_command_busy_32002_requires_data_honk_busy() {
    let (mut core, _) = new_test_core();

    // Active run running
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    // Queue /model
    core.handle(Input::Line("/model claude-opus-5-5".into()));

    // Run ends -> dispatches set_config_option
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let model_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // ACP ResourceNotFound: -32002 WITHOUT data: {"honk": "busy"}
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": model_req_id,
        "error": { "code": -32002, "message": "Resource not found" }
    })));

    // Must NOT requeue
    assert_eq!(core.local_queue().len(), 0);
    // Must show error notice
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.kind == NoticeKind::Error && n.text == "Resource not found"
    )));
    // Must send silent _honk/model/list to adopt current
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, .. } if method == "_honk/model/list"
    )));
}

#[test]
fn test_model_set_other_error_emits_notice_and_sends_silent_list_to_adopt_current() {
    let (mut core, _) = new_test_core();

    let effs = core.handle(Input::Line("/model claude-opus-5-5".into()));
    let model_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Server returns error e.g. -32603
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": model_req_id,
        "error": { "code": -32603, "message": "internal error" }
    })));

    // Shows error notice
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.kind == NoticeKind::Error && n.text == "internal error"
    )));

    // Sends silent _honk/model/list
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .expect("must send silent _honk/model/list on set error");

    // Silent list replies with current
    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "current": "adopted-model",
            "models": []
        }
    })));

    assert_eq!(core.model(), Some("adopted-model"));
    assert!(!reply_effs.iter().any(|e| matches!(e, Effect::Notice(_))));
}

#[test]
fn test_typo_model_id_not_recorded_in_recents() {
    let (mut core, _) = new_test_core();

    // Models listed reply received -> models_listed becomes true
    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "current": "claude-opus-5-5",
            "models": [{"id": "claude-opus-5-5"}]
        }
    })));

    // 1. Valid model -> recorded
    let effs = core.handle(Input::Line("/model claude-opus-5-5".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();
    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "configOptions": [{"id": "model", "currentValue": "claude-opus-5-5"}]
        }
    })));
    assert!(reply_effs.iter().any(|e| matches!(
        e,
        Effect::RecordRecentModel(m) if m == "claude-opus-5-5"
    )));

    // 2. Typo model -> NOT recorded
    let effs = core.handle(Input::Line("/model typo-model-id".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();
    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "configOptions": [{"id": "model", "currentValue": "typo-model-id"}]
        }
    })));
    assert!(
        !reply_effs
            .iter()
            .any(|e| matches!(e, Effect::RecordRecentModel(_)))
    );
}

#[test]
fn test_model_set_with_empty_id_does_not_panic() {
    let (mut core, _) = new_test_core();

    // Bare /model requests list
    let effs = core.handle(Input::Line("/model".into()));
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, .. } if method == "_honk/model/list"
    )));

    // /model with whitespace only requests list
    let effs = core.handle(Input::Line("/model   ".into()));
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, .. } if method == "_honk/model/list"
    )));

    // handle_model_set_command with empty ID returns usage warning, does not panic
    let effs = core.handle_model_set_command("", None, false);
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.kind == NoticeKind::Warning && n.text == "usage: /model [id]"
    )));

    let effs = core.handle_model_set_command("   ", None, true);
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.kind == NoticeKind::Warning && n.text == "usage: /model [id]"
    )));

    // handle_queued_model_command and handle_queued_model_set with empty ID do not panic
    let mut effs = Vec::new();
    core.handle_queued_model_command("/model", 0, &mut effs);
    core.handle_queued_model_command("/model   ", 0, &mut effs);
    core.handle_queued_model_set("", 0, &mut effs);
    core.handle_queued_model_set("   ", 0, &mut effs);
}

#[test]
fn test_recents_recording_hygiene_before_and_after_models_listed() {
    let (mut core, _) = new_test_core();
    assert!(!core.models_listed());

    // 1. Before models_listed, switching to ANY model succeeds and records recent (e.g. old honkd)
    let effs = core.handle(Input::Line("/model custom-unlisted-model".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "configOptions": [{"id": "model", "currentValue": "custom-unlisted-model"}]
        }
    })));
    // Should be recorded before models_listed
    assert!(reply_effs.iter().any(|e| matches!(
        e,
        Effect::RecordRecentModel(m) if m == "custom-unlisted-model"
    )));

    // 2. Now receive _honk/model/list reply
    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "current": "claude-opus-5-5",
            "models": [{"id": "claude-opus-5-5"}]
        }
    })));
    assert!(core.models_listed());

    // 3. After models_listed, typo is NOT recorded
    let effs = core.handle(Input::Line("/model typo-model-id".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();
    let reply_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "configOptions": [{"id": "model", "currentValue": "typo-model-id"}]
        }
    })));
    assert!(
        !reply_effs
            .iter()
            .any(|e| matches!(e, Effect::RecordRecentModel(_)))
    );
}

#[test]
fn test_help_command_includes_undo_and_redo() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/help".into()));
    let notice = effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(&n.text),
            _ => None,
        })
        .unwrap();
    assert!(notice.contains("/undo"));
    assert!(notice.contains("/redo"));
}

#[test]
fn test_undo_idle_sends_request() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/undo".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/undo"))
        .expect("should send _honk/undo request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["sessionId"], "test-session");
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt")),
        "/undo must never be sent as a prompt"
    );
}

#[test]
fn test_undo_success_returned_notice() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/undo".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/undo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/undo request");

    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "turns": 1,
            "text": "my previous prompt",
            "messageId": "msg_honk_123"
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));
    let notice = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice on undo success");

    assert_eq!(notice.kind, NoticeKind::Returned);
    assert_eq!(
        notice.text,
        "undid 1 turn; files are not restored. /redo restores."
    );
    assert_eq!(notice.returned_text.as_deref(), Some("my previous prompt"));
    assert!(notice.note_composer_refill);

    // Also test plural turns formatting
    let effs2 = core.handle(Input::Line("/undo".into()));
    let req_id2 = effs2
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/undo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/undo request");

    let resp2 = json!({
        "jsonrpc": "2.0",
        "id": req_id2,
        "result": {
            "turns": 2,
            "text": "another prompt",
            "messageId": "msg_honk_456"
        }
    });

    let resp_effs2 = core.handle(Input::Frame(resp2));
    let notice2 = resp_effs2
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .unwrap();

    assert_eq!(
        notice2.text,
        "undid 2 turns; files are not restored. /redo restores."
    );
    assert_eq!(notice2.returned_text.as_deref(), Some("another prompt"));
    assert!(notice2.note_composer_refill);

    // Empty text: no composer refill note
    let effs3 = core.handle(Input::Line("/undo".into()));
    let req_id3 = effs3
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/undo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/undo request");
    let resp3 = json!({
        "jsonrpc": "2.0",
        "id": req_id3,
        "result": {
            "turns": 1,
            "text": "",
            "messageId": "msg_honk_789"
        }
    });
    let resp_effs3 = core.handle(Input::Frame(resp3));
    let notice3 = resp_effs3
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .unwrap();
    assert!(!notice3.note_composer_refill);
    assert_eq!(notice3.returned_text.as_deref(), Some(""));
}

#[test]
fn test_undo_error_warning_notice() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/undo".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/undo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/undo request");

    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {
            "code": -32002,
            "message": "nothing to undo"
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));
    let notice = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice on undo error");

    assert_eq!(notice.kind, NoticeKind::Warning);
    assert_eq!(notice.text, "undo: nothing to undo");
}

#[test]
fn test_undo_refused_while_busy() {
    // 1. Refused while run is active
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_foreign" } }
            }
        }
    })));
    assert!(core.run_state().is_running());

    let effs = core.handle(Input::Line("/undo".into()));
    assert!(has_notice(&effs, "can't undo while a turn is running"));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/undo"))
    );

    // 2. Refused while prompt is in flight
    let (mut core, _) = new_test_core();
    core.handle(Input::Line("run something".into()));
    assert!(core.prompt_in_flight());

    let effs = core.handle(Input::Line("/undo".into()));
    assert!(has_notice(&effs, "can't undo while a prompt is in flight"));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/undo"))
    );

    // 3. Refused while permission is pending
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": 99,
        "method": "session/request_permission",
        "params": {
            "options": [{ "optionId": "opt1", "name": "Allow", "kind": "allow_once" }],
            "toolCall": { "title": "shell" }
        }
    })));
    assert!(!core.pending_permissions().is_empty());

    let effs = core.handle(Input::Line("/undo".into()));
    assert!(has_notice(
        &effs,
        "can't undo while a permission request is pending"
    ));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/undo"))
    );

    // 4. Refused while prompts are queued
    let (mut core, _) = new_test_core();
    // Simulate foreign run then queue two lines
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_foreign" } }
            }
        }
    })));
    core.handle(Input::Line("queued text 1".into()));
    core.handle(Input::Line("queued text 2".into()));
    // End the foreign run: first queued line is dispatched as prompt, second remains queued
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    assert!(core.queued_len() > 0);

    let effs = core.handle(Input::Line("/undo".into()));
    assert!(has_notice(&effs, "can't undo while prompts are queued"));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/undo"))
    );
}

#[test]
fn test_redo_idle_sends_request() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/redo".into()));
    let req = effs
        .iter()
        .find(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/redo"))
        .expect("should send _honk/redo request");
    let Effect::Request { params, .. } = req else {
        panic!()
    };
    assert_eq!(params["sessionId"], "test-session");
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt")),
        "/redo must never be sent as a prompt"
    );
}

#[test]
fn test_redo_success_not_cleared() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/redo".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/redo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/redo request");

    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "restored": 1,
            "cleared": false
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));
    let notice = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice on redo success");

    assert_eq!(notice.kind, NoticeKind::Info);
    assert_eq!(notice.text, "restored 1 turn");

    // Also test plural restored formatting
    let effs2 = core.handle(Input::Line("/redo".into()));
    let req_id2 = effs2
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/redo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/redo request");

    let resp2 = json!({
        "jsonrpc": "2.0",
        "id": req_id2,
        "result": {
            "restored": 3,
            "cleared": false
        }
    });

    let resp_effs2 = core.handle(Input::Frame(resp2));
    let notice2 = resp_effs2
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .unwrap();

    assert_eq!(notice2.text, "restored 3 turns");
}

#[test]
fn test_redo_success_cleared() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/redo".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/redo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/redo request");

    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "restored": 1,
            "cleared": true
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));
    let notice = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice on redo success");

    assert_eq!(notice.kind, NoticeKind::Info);
    assert_eq!(notice.text, "restored 1 turn — nothing left to redo");
}

#[test]
fn test_redo_error_warning_notice() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/redo".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/redo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/redo request");

    let resp = json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {
            "code": -32002,
            "message": "nothing to redo"
        }
    });

    let resp_effs = core.handle(Input::Frame(resp));
    let notice = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice on redo error");

    assert_eq!(notice.kind, NoticeKind::Warning);
    assert_eq!(notice.text, "redo: nothing to redo");
}

#[test]
fn test_redo_refused_while_busy() {
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_foreign" } }
            }
        }
    })));
    assert!(core.run_state().is_running());

    let effs = core.handle(Input::Line("/redo".into()));
    assert!(has_notice(&effs, "can't redo while a turn is running"));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/redo"))
    );
}

#[test]
fn test_undo_and_redo_arguments_rejected() {
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/undo extra".into()));
    assert!(has_notice(&effs, "/undo takes no arguments"));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/undo"))
    );

    let effs = core.handle(Input::Line("/redo extra".into()));
    assert!(has_notice(&effs, "/redo takes no arguments"));
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "_honk/redo"))
    );
}

#[test]
fn test_honk_notice_notification() {
    let (mut core, _) = new_test_core();

    // 1. Warning notice
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/notice",
        "params": {
            "sessionId": "ses_1",
            "level": "warning",
            "message": "undo could not be made permanent"
        }
    })));
    let notice = effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice effect");
    assert_eq!(notice.kind, NoticeKind::Warning);
    assert_eq!(notice.text, "undo could not be made permanent");

    // 2. Info notice (default / level: "info")
    let effs2 = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/notice",
        "params": {
            "sessionId": "ses_1",
            "level": "info",
            "message": "some info notice"
        }
    })));
    let notice2 = effs2
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice effect");
    assert_eq!(notice2.kind, NoticeKind::Info);
    assert_eq!(notice2.text, "some info notice");
}

#[test]
fn test_undo_then_redo_emits_returned_clear() {
    let (mut core, _) = new_test_core();

    // 1. Send /undo
    let undo_effs = core.handle(Input::Line("/undo".into()));
    let undo_req_id = undo_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/undo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/undo");

    let undo_resp = json!({
        "jsonrpc": "2.0",
        "id": undo_req_id,
        "result": {
            "turns": 1,
            "text": "my undone prompt text",
            "messageId": "msg_1"
        }
    });
    let undo_resp_effs = core.handle(Input::Frame(undo_resp));
    let undo_notice = undo_resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice on undo success");
    assert_eq!(undo_notice.kind, NoticeKind::Returned);
    assert_eq!(
        undo_notice.returned_text.as_deref(),
        Some("my undone prompt text")
    );

    // 2. Send /redo
    let redo_effs = core.handle(Input::Line("/redo".into()));
    let redo_req_id = redo_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/redo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/redo");

    let redo_resp = json!({
        "jsonrpc": "2.0",
        "id": redo_req_id,
        "result": {
            "restored": 1,
            "cleared": true
        }
    });
    let redo_resp_effs = core.handle(Input::Frame(redo_resp));
    let redo_notice = redo_resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected notice on redo success");
    assert_eq!(redo_notice.kind, NoticeKind::Info);
    assert_eq!(
        redo_notice.returned_clear.as_deref(),
        Some("my undone prompt text")
    );
}

#[test]
fn test_model_same_provider_set_unchanged_one_request() {
    let (mut core, _) = new_test_core();

    // Set initial configOptions with provider gcp_vertex_ai and model claude-opus-5-5
    core.set_config_options(&json!([
        {
            "id": "provider",
            "currentValue": "gcp_vertex_ai",
            "options": [{"value": "gcp_vertex_ai"}]
        },
        {
            "id": "model",
            "currentValue": "claude-opus-5-5",
            "options": [{"value": "claude-opus-5-5"}, {"value": "gemini-3.8-flash"}]
        }
    ]));

    // Feed model list containing gemini-3.8-flash on gcp_vertex_ai
    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "gcp_vertex_ai",
            "current": "claude-opus-5-5",
            "models": [
                { "id": "claude-opus-5-5", "name": "Claude Opus 5.5", "source": "configured", "provider": "gcp_vertex_ai" },
                { "id": "gemini-3.8-flash", "name": "Gemini 3.8 Flash", "source": "configured", "provider": "gcp_vertex_ai" }
            ]
        }
    })));

    // User switches to gemini-3.8-flash (same provider)
    let effs = core.handle(Input::Line("/model gemini-3.8-flash".into()));

    // Exactly one session/set_config_option request for "model"
    let set_reqs: Vec<_> = effs
        .iter()
        .filter_map(|e| match e {
            Effect::Request { id, method, params } if method == "session/set_config_option" => {
                Some((*id, params.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(set_reqs.len(), 1);
    assert_eq!(set_reqs[0].1["configId"], "model");
    assert_eq!(set_reqs[0].1["value"], "gemini-3.8-flash");

    // Success reply
    let reply = json!({
        "jsonrpc": "2.0",
        "id": set_reqs[0].0,
        "result": {
            "configOptions": [
                { "id": "provider", "currentValue": "gcp_vertex_ai" },
                { "id": "model", "currentValue": "gemini-3.8-flash" }
            ]
        }
    });
    let reply_effs = core.handle(Input::Frame(reply));
    assert!(reply_effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.text == "model: claude-opus-5-5 → gemini-3.8-flash"
    )));
    assert!(reply_effs.iter().any(|e| matches!(
        e,
        Effect::RecordRecentModel(m) if m == "gemini-3.8-flash"
    )));
}

#[test]
fn test_model_cross_provider_set_emits_provider_then_model() {
    let (mut core, _) = new_test_core();

    // Initial provider is gcp_vertex_ai, model claude-opus-5-5
    core.set_config_options(&json!([
        {
            "id": "provider",
            "currentValue": "gcp_vertex_ai",
            "options": [{"value": "gcp_vertex_ai"}]
        },
        {
            "id": "model",
            "currentValue": "claude-opus-5-5",
            "options": [{"value": "claude-opus-5-5"}]
        }
    ]));

    // Model list has gpt-6-astra on codex_lb
    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "gcp_vertex_ai",
            "current": "claude-opus-5-5",
            "models": [
                { "id": "claude-opus-5-5", "name": "Claude Opus 5.5", "source": "configured", "provider": "gcp_vertex_ai" },
                { "id": "gpt-6-astra", "name": "GPT-6 Astra", "source": "configured", "provider": "codex_lb" }
            ]
        }
    })));

    // Switch to gpt-6-astra -> must emit provider step first
    let effs = core.handle(Input::Line("/model gpt-6-astra".into()));
    assert!(core.has_pending_model_mutation());

    let provider_req = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, params } if method == "session/set_config_option" => {
                Some((*id, params.clone()))
            }
            _ => None,
        })
        .expect("expected provider request");
    assert_eq!(provider_req.1["configId"], "provider");
    assert_eq!(provider_req.1["value"], "codex_lb");

    // Reply for provider step arrives -> provider notice emitted and model step dispatched
    let provider_reply = json!({
        "jsonrpc": "2.0",
        "id": provider_req.0,
        "result": {
            "configOptions": [
                { "id": "provider", "currentValue": "codex_lb" },
                { "id": "model", "currentValue": "default-codex-model" }
            ]
        }
    });
    let step2_effs = core.handle(Input::Frame(provider_reply));
    assert!(core.has_pending_model_mutation());

    // Notice for provider change
    assert!(step2_effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.text == "provider: gcp_vertex_ai → codex_lb"
    )));

    // Model step request
    let model_req = step2_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, params } if method == "session/set_config_option" => {
                Some((*id, params.clone()))
            }
            _ => None,
        })
        .expect("expected model request");
    assert_eq!(model_req.1["configId"], "model");
    assert_eq!(model_req.1["value"], "gpt-6-astra");

    // Reply for model step arrives -> model notice and record recent emitted
    let model_reply = json!({
        "jsonrpc": "2.0",
        "id": model_req.0,
        "result": {
            "configOptions": [
                { "id": "provider", "currentValue": "codex_lb" },
                { "id": "model", "currentValue": "gpt-6-astra" }
            ]
        }
    });
    let final_effs = core.handle(Input::Frame(model_reply));
    assert!(!core.has_pending_model_mutation());

    assert!(final_effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.text == "model: claude-opus-5-5 → gpt-6-astra"
    )));
    assert!(final_effs.iter().any(|e| matches!(
        e,
        Effect::RecordRecentModel(m) if m == "gpt-6-astra"
    )));
}

#[test]
fn test_model_cross_provider_error_on_provider_step() {
    let (mut core, _) = new_test_core();

    core.set_config_options(&json!([
        { "id": "provider", "currentValue": "gcp_vertex_ai" },
        { "id": "model", "currentValue": "claude-opus-5-5" }
    ]));

    // Model list has gpt-6-astra on codex_lb
    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "gcp_vertex_ai",
            "current": "claude-opus-5-5",
            "models": [
                { "id": "gpt-6-astra", "name": "GPT-6 Astra", "source": "configured", "provider": "codex_lb" }
            ]
        }
    })));

    let effs = core.handle(Input::Line("/model gpt-6-astra".into()));
    let provider_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Provider step returns error
    let err_frame = json!({
        "jsonrpc": "2.0",
        "id": provider_req_id,
        "error": {
            "code": -32603,
            "message": "custom provider codex_lb unreachable"
        }
    });
    let err_effs = core.handle(Input::Frame(err_frame));
    assert!(!core.has_pending_model_mutation());

    // Notice names the step and provider
    let notice = err_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("expected error notice");
    assert_eq!(notice.kind, NoticeKind::Error);
    assert_eq!(
        notice.text,
        "provider switch to codex_lb failed: custom provider codex_lb unreachable"
    );

    // Triggers silent list refresh
    assert!(err_effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, .. } if method == "_honk/model/list"
    )));

    // No model request emitted
    assert!(!err_effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, .. } if method == "session/set_config_option"
    )));
}

#[test]
fn test_model_cross_provider_busy_32002_requeues_bounded() {
    let (mut core, _) = new_test_core();

    // Active run
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_1" } }
            }
        }
    })));

    core.set_config_options(&json!([
        { "id": "provider", "currentValue": "gcp_vertex_ai" },
        { "id": "model", "currentValue": "claude-opus-5-5" }
    ]));

    // Feed model list so codex_lb is known
    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "gcp_vertex_ai",
            "current": "claude-opus-5-5",
            "models": [
                { "id": "gpt-6-astra", "name": "GPT-6 Astra", "source": "configured", "provider": "codex_lb" }
            ]
        }
    })));

    // Queue /model gpt-6-astra during active run
    core.handle(Input::Line("/model gpt-6-astra".into()));
    assert_eq!(core.local_queue().len(), 1);

    // Run 1 ends -> queued /model gpt-6-astra dispatched (Attempt 1)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let req_id1 = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .expect("should dispatch queued provider request");

    // Provider step returns busy 1
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id1,
        "error": {
            "code": -32002,
            "message": "session is busy; try after this turn",
            "data": { "honk": "busy" }
        }
    })));
    assert!(!has_notice(&effs, "session is busy"));
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0], ("/model gpt-6-astra".to_string(), 1));

    // Run 2 ends -> flushed -> attempt 2
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let req_id2 = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Provider step returns busy 2
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id2,
        "error": {
            "code": -32002,
            "message": "session is busy; try after this turn",
            "data": { "honk": "busy" }
        }
    })));
    assert!(!has_notice(&effs, "session is busy"));
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0], ("/model gpt-6-astra".to_string(), 2));

    // Run 3 ends -> flushed -> attempt 3
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let req_id3 = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Provider step returns busy 3 -> count reaches 3
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id3,
        "error": {
            "code": -32002,
            "message": "session is busy; try after this turn",
            "data": { "honk": "busy" }
        }
    })));
    assert!(!has_notice(&effs, "session is busy"));
    assert_eq!(core.local_queue().len(), 1);

    // Run 4 ends -> flushed -> attempt 4
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    let req_id4 = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Provider step returns busy 4 (requeues >= 3 -> fails, does not requeue)
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id4,
        "error": {
            "code": -32002,
            "message": "session is busy; try after this turn",
            "data": { "honk": "busy" }
        }
    })));
    assert_eq!(core.local_queue().len(), 0);
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.kind == NoticeKind::Error && n.text.contains("provider switch to codex_lb failed")
    )));
}

#[test]
fn test_model_explicit_provider_slash_syntax() {
    let (mut core, _) = new_test_core();

    core.set_config_options(&json!([
        { "id": "provider", "currentValue": "gcp_vertex_ai" },
        { "id": "model", "currentValue": "claude-opus-5-5" }
    ]));

    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "gcp_vertex_ai",
            "current": "claude-opus-5-5",
            "models": [
                { "id": "shared-id", "name": "Vertex Shared", "source": "configured", "provider": "gcp_vertex_ai" },
                { "id": "shared-id", "name": "Codex Shared", "source": "configured", "provider": "codex_lb" }
            ]
        }
    })));

    // Explicit provider names codex_lb
    let effs = core.handle(Input::Line("/model codex_lb/shared-id".into()));
    let provider_req = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, params } if method == "session/set_config_option" => {
                Some((*id, params.clone()))
            }
            _ => None,
        })
        .expect("expected provider request");
    assert_eq!(provider_req.1["configId"], "provider");
    assert_eq!(provider_req.1["value"], "codex_lb");

    // Success on provider step
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": provider_req.0,
        "result": {
            "configOptions": [
                { "id": "provider", "currentValue": "codex_lb" },
                { "id": "model", "currentValue": "prev-model" }
            ]
        }
    })));

    // Model step uses shared-id
    let model_req = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, params } if method == "session/set_config_option" => {
                Some((*id, params.clone()))
            }
            _ => None,
        })
        .expect("expected model request");
    assert_eq!(model_req.1["configId"], "model");
    assert_eq!(model_req.1["value"], "shared-id");
}

#[test]
fn test_model_cross_provider_blocks_prompts_until_model_step_completes() {
    let (mut core, _) = new_test_core();

    core.set_config_options(&json!([
        { "id": "provider", "currentValue": "gcp_vertex_ai" },
        { "id": "model", "currentValue": "claude-opus-5-5" }
    ]));

    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "gcp_vertex_ai",
            "current": "claude-opus-5-5",
            "models": [
                { "id": "gpt-6-astra", "name": "GPT-6 Astra", "source": "configured", "provider": "codex_lb" }
            ]
        }
    })));

    // Switch model
    let effs = core.handle(Input::Line("/model gpt-6-astra".into()));
    let prov_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // 1. Submit prompt while provider step is in-flight -> prompt must be queued
    let prompt_effs = core.handle(Input::Line("hello during switch".into()));
    assert!(prompt_effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.text.contains("queued until the model switch completes")
    )));
    assert!(!prompt_effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, .. } if method == "session/prompt"
    )));
    assert_eq!(core.local_queue().len(), 1);

    // Provider step succeeds -> model step is in-flight
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": prov_req_id,
        "result": {
            "configOptions": [
                { "id": "provider", "currentValue": "codex_lb" },
                { "id": "model", "currentValue": "interim-model" }
            ]
        }
    })));
    let model_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Prompt is STILL in local_queue because model step is in-flight
    assert_eq!(core.local_queue().len(), 1);

    // 2. Model step succeeds -> prompt is flushed!
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": model_req_id,
        "result": {
            "configOptions": [
                { "id": "provider", "currentValue": "codex_lb" },
                { "id": "model", "currentValue": "gpt-6-astra" }
            ]
        }
    })));

    assert_eq!(core.local_queue().len(), 0);
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, .. } if method == "session/prompt"
    )));
}

#[test]
fn test_provider_change_live_notice() {
    let (mut core, _) = new_test_core();

    // Provider initially gcp_vertex_ai
    core.set_config_options(&json!([
        { "id": "provider", "currentValue": "gcp_vertex_ai" },
        { "id": "model", "currentValue": "claude-opus-5-5" }
    ]));

    // Live update arrives changing provider to codex_lb
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": [
                    { "id": "provider", "currentValue": "codex_lb" },
                    { "id": "model", "currentValue": "gpt-6-astra" }
                ]
            }
        }
    })));

    let notices: Vec<_> = effs
        .iter()
        .filter_map(|e| match e {
            Effect::Notice(n) => Some(n.text.clone()),
            _ => None,
        })
        .collect();
    assert!(notices.contains(&"provider: gcp_vertex_ai → codex_lb".to_string()));
    assert!(notices.contains(&"model: claude-opus-5-5 → gpt-6-astra".to_string()));
}

#[test]
fn test_model_step_failure_after_provider_success_notice_and_queue_held() {
    let (mut core, _) = new_test_core();

    core.set_config_options(&json!([
        { "id": "provider", "currentValue": "gcp_vertex_ai" },
        { "id": "model", "currentValue": "claude-opus-5-5" }
    ]));

    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "gcp_vertex_ai",
            "current": "claude-opus-5-5",
            "models": [
                { "id": "claude-opus-5-5", "name": "Claude Opus 5.5", "source": "configured", "provider": "gcp_vertex_ai" },
                { "id": "bad-model", "name": "Bad Model", "source": "configured", "provider": "codex_lb" },
                { "id": "good-model", "name": "Good Model", "source": "configured", "provider": "codex_lb" }
            ]
        }
    })));

    // Switch model to codex_lb/bad-model
    let effs = core.handle(Input::Line("/model codex_lb/bad-model".into()));
    let prov_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // While provider switch is in flight, queue a prompt
    let _prompt_effs = core.handle(Input::Line("hello while pending".into()));
    assert_eq!(core.local_queue().len(), 1);

    // Provider step succeeds: goose sets provider to codex_lb and interim model to codex-default
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": prov_req_id,
        "result": {
            "configOptions": [
                { "id": "provider", "currentValue": "codex_lb" },
                { "id": "model", "currentValue": "codex-default" }
            ]
        }
    })));
    let model_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Now model step fails with error
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": model_req_id,
        "error": {
            "code": -32603,
            "message": "model not supported"
        }
    })));

    // Notice text must match:
    // model switch to <id> failed after provider switch to <provider>; session is now on <provider>/<current model>
    let error_notice = effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) if n.kind == NoticeKind::Error => Some(&n.text),
            _ => None,
        })
        .expect("expected error notice");
    assert_eq!(
        error_notice,
        "model switch to bad-model failed after provider switch to codex_lb; session is now on codex_lb/codex-default"
    );

    // Prompt MUST NOT have been sent! local_queue must still have the held prompt!
    assert!(
        !effs
            .iter()
            .any(|e| matches!(e, Effect::Request { method, .. } if method == "session/prompt"))
    );
    assert_eq!(core.local_queue().len(), 1);

    // When user sends a new line (e.g. another prompt or user input), queued prompts go out
    let effs = core.handle(Input::Line("hello after failure".into()));
    assert_eq!(core.local_queue().len(), 1); // first prompt sent, new prompt queued behind it
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Request { method, params, .. }
            if method == "session/prompt"
                && params["prompt"][0]["text"] == "hello while pending"
    )));
}

#[test]
fn test_picker_select_while_busy_preserves_provider() {
    let (mut core, _) = new_test_core();

    core.set_config_options(&json!([
        { "id": "provider", "currentValue": "gcp_vertex_ai" },
        { "id": "model", "currentValue": "claude-opus-5-5" }
    ]));

    // Mark run as active
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run-42" } }
            }
        }
    })));

    // Picker select for gpt-6-astra on codex_lb while busy
    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "gcp_vertex_ai",
            "current": "claude-opus-5-5",
            "models": [
                { "id": "claude-opus-5-5", "name": "Claude Opus 5.5", "source": "configured", "provider": "gcp_vertex_ai" },
                { "id": "gpt-6-astra", "name": "GPT-6 Astra", "source": "configured", "provider": "codex_lb" }
            ]
        }
    })));

    let effs = core.handle_model_set_command("gpt-6-astra", Some("codex_lb"), true);
    assert!(effs.iter().any(|e| matches!(
        e,
        Effect::Notice(n) if n.text == "queued: /model codex_lb/gpt-6-astra"
    )));
    assert_eq!(core.local_queue().len(), 1);
    assert_eq!(core.local_queue()[0].0, "/model codex_lb/gpt-6-astra");

    // Run finishes -> queued command is dispatched
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));

    // First request must be provider step for codex_lb!
    let _prov_req = effs
        .iter()
        .find(|e| {
            matches!(
                e,
                Effect::Request { method, params, .. }
                    if method == "session/set_config_option"
                        && params.get("configId") == Some(&json!("provider"))
                        && params.get("value") == Some(&json!("codex_lb"))
            )
        })
        .expect("should dispatch provider request for codex_lb");
}

#[test]
fn test_model_cross_provider_same_id_two_providers_core_resolution() {
    let (mut core, _) = new_test_core();

    core.set_config_options(&json!([
        { "id": "provider", "currentValue": "prov_a" },
        { "id": "model", "currentValue": "shared-model" }
    ]));

    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "prov_a",
            "current": "shared-model",
            "models": [
                { "id": "shared-model", "name": "Shared A", "source": "configured", "provider": "prov_a" },
                { "id": "shared-model", "name": "Shared B", "source": "configured", "provider": "prov_b" },
                { "id": "b-only", "name": "B Only", "source": "configured", "provider": "prov_b" }
            ]
        }
    })));

    // When on prov_a, bare "shared-model" resolves to prov_a (current provider first)
    let (p, m) = core.resolve_target_provider("shared-model", None);
    assert_eq!(p.as_deref(), Some("prov_a"));
    assert_eq!(m, "shared-model");

    // With explicit provider, resolves to explicit provider
    let (p, m) = core.resolve_target_provider("shared-model", Some("prov_b"));
    assert_eq!(p.as_deref(), Some("prov_b"));
    assert_eq!(m, "shared-model");

    // Model only on prov_b resolves to prov_b
    let (p, m) = core.resolve_target_provider("b-only", None);
    assert_eq!(p.as_deref(), Some("prov_b"));
    assert_eq!(m, "b-only");
}

#[test]
fn test_model_cross_provider_slash_in_exact_id_first() {
    let (mut core, _) = new_test_core();

    core.set_config_options(&json!([
        { "id": "provider", "currentValue": "prov_a" },
        { "id": "model", "currentValue": "base-model" }
    ]));

    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "prov_a",
            "current": "base-model",
            "models": [
                { "id": "org/model-name", "name": "Org Model", "source": "configured", "provider": "prov_a" },
                { "id": "model-name", "name": "Other Model", "source": "configured", "provider": "org" }
            ]
        }
    })));

    // "org/model-name" matches exact ID in listed_models first, so provider is prov_a, not "org"
    let (p, m) = core.resolve_target_provider("org/model-name", None);
    assert_eq!(p.as_deref(), Some("prov_a"));
    assert_eq!(m, "org/model-name");
}

#[test]
fn test_model_cross_provider_provider_step_only_when_current_provider_known() {
    let (mut core, _) = new_test_core();
    assert!(core.provider().is_none());

    // Switch model with provider prefix
    let effs = core.handle(Input::Line("/model codex_lb/gpt-6-astra".into()));
    let req = effs
        .iter()
        .find(|e| {
            matches!(
                e,
                Effect::Request { method, .. } if method == "session/set_config_option"
            )
        })
        .expect("should send request");

    match req {
        Effect::Request { params, .. } => {
            assert_eq!(params.get("configId"), Some(&json!("model")));
        }
        _ => unreachable!(),
    }
}

#[test]
fn test_model_cross_provider_suppresses_intermediate_model_notice() {
    let (mut core, _) = new_test_core();

    core.set_config_options(&json!([
        { "id": "provider", "currentValue": "gcp_vertex_ai" },
        { "id": "model", "currentValue": "claude-opus-5-5" }
    ]));

    let effs = core.handle(Input::Line("/model".into()));
    let list_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/model/list" => Some(*id),
            _ => None,
        })
        .unwrap();

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_req_id,
        "result": {
            "provider": "gcp_vertex_ai",
            "current": "claude-opus-5-5",
            "models": [
                { "id": "claude-opus-5-5", "name": "Claude Opus 5.5", "source": "configured", "provider": "gcp_vertex_ai" },
                { "id": "gpt-6-astra", "name": "GPT-6 Astra", "source": "configured", "provider": "codex_lb" }
            ]
        }
    })));

    // Switch to codex_lb/gpt-6-astra
    let effs = core.handle(Input::Line("/model codex_lb/gpt-6-astra".into()));
    let prov_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Goose sends intermediate config_option_update with provider default model "gpt-4o"
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "config_option_update",
                "configOptions": [
                    { "id": "provider", "currentValue": "codex_lb" },
                    { "id": "model", "currentValue": "gpt-4o" }
                ]
            }
        }
    })));

    let notices: Vec<_> = effs
        .iter()
        .filter_map(|e| match e {
            Effect::Notice(n) => Some(n.text.clone()),
            _ => None,
        })
        .collect();

    // Provider notice IS emitted
    assert!(notices.contains(&"provider: gcp_vertex_ai → codex_lb".to_string()));
    // Intermediate model notice MUST NOT be emitted!
    assert!(
        !notices.iter().any(|t| t.contains("gpt-4o")),
        "intermediate model notice should be suppressed: {notices:?}"
    );

    // Provider response arrives
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": prov_req_id,
        "result": {
            "configOptions": [
                { "id": "provider", "currentValue": "codex_lb" },
                { "id": "model", "currentValue": "gpt-4o" }
            ]
        }
    })));
    let prov_res_notices: Vec<_> = effs
        .iter()
        .filter_map(|e| match e {
            Effect::Notice(n) => Some(n.text.clone()),
            _ => None,
        })
        .collect();
    assert!(
        !prov_res_notices.iter().any(|t| t.contains("gpt-4o")),
        "intermediate model notice should be suppressed in prov response: {prov_res_notices:?}"
    );

    let model_req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/set_config_option" => {
                Some(*id)
            }
            _ => None,
        })
        .unwrap();

    // Final model step succeeds -> notice shows claude-opus-5-5 → gpt-6-astra directly!
    let effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": model_req_id,
        "result": {
            "configOptions": [
                { "id": "provider", "currentValue": "codex_lb" },
                { "id": "model", "currentValue": "gpt-6-astra" }
            ]
        }
    })));
    let final_notices: Vec<_> = effs
        .iter()
        .filter_map(|e| match e {
            Effect::Notice(n) => Some(n.text.clone()),
            _ => None,
        })
        .collect();
    assert!(
        final_notices.contains(&"model: claude-opus-5-5 → gpt-6-astra".to_string()),
        "expected final model notice: {final_notices:?}"
    );
}

#[test]
fn test_undo_slice_notice_and_trash_commands() {
    let (mut core, _) = new_test_core();

    // 1. /undo sends _honk/undo without confirm
    let effs = core.handle(Input::Line("/undo".into()));
    let (req_id, params) = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, params } if method == "_honk/undo" => {
                Some((*id, params.clone()))
            }
            _ => None,
        })
        .expect("should send _honk/undo");
    assert!(params.get("confirm").is_none());

    let resp_effs = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {
            "batchId": "trash_1",
            "turns": 1,
            "rowCount": 14,
            "steerCount": 2,
            "laterTurnCount": 5,
            "text": "my prompt",
            "messageId": "msg_honk_1"
        }
    })));
    let notice = resp_effs
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("undo notice");
    assert_eq!(
        notice.text,
        "undid 1 turn (14 msgs, 2 steers); kept 5 later turns. Files are not restored; /redo restores."
    );

    // 1b. Non-human sender label appears in undo notice; slash-prefixed human prompt escapes to `//`
    let effs_swarm = core.handle(Input::Line("/undo".into()));
    let req_swarm = effs_swarm
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/undo" => Some(*id),
            _ => None,
        })
        .unwrap();
    let resp_swarm = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_swarm,
        "result": {
            "batchId": "trash_2",
            "turns": 1,
            "rowCount": 2,
            "steerCount": 0,
            "laterTurnCount": 0,
            "text": "",
            "sender": "swarm: peer",
            "messageId": "msg_s1"
        }
    })));
    let swarm_notice = resp_swarm
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .unwrap();
    assert_eq!(
        swarm_notice.text,
        "undid 1 turn (swarm: peer, 2 msgs); files are not restored. /redo restores."
    );
    assert!(!swarm_notice.note_composer_refill);

    let effs_slash = core.handle(Input::Line("/undo".into()));
    let req_slash = effs_slash
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/undo" => Some(*id),
            _ => None,
        })
        .unwrap();
    let resp_slash = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_slash,
        "result": {
            "batchId": "trash_3",
            "turns": 1,
            "rowCount": 2,
            "steerCount": 0,
            "laterTurnCount": 0,
            "text": "/literal",
            "messageId": "msg_h2"
        }
    })));
    let slash_notice = resp_slash
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .unwrap();
    assert_eq!(slash_notice.returned_text.as_deref(), Some("//literal"));

    // 2. /redo with laterTurnsExist notes in-place restore
    let redo_effs = core.handle(Input::Line("/redo".into()));
    let redo_id = redo_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/redo" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/redo");
    let redo_resp = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": redo_id,
        "result": {
            "restored": 1,
            "cleared": true,
            "laterTurnsExist": true
        }
    })));
    let redo_notice = redo_resp
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("redo notice");
    assert_eq!(
        redo_notice.text,
        "restored 1 turn in place (later turns did not see it) — nothing left to redo"
    );

    // 3. /trash list + /trash restore 1
    let list_effs = core.handle(Input::Line("/trash".into()));
    let list_id = list_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "_honk/trash/list" => Some(*id),
            _ => None,
        })
        .expect("should send _honk/trash/list");
    let list_resp = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": list_id,
        "result": {
            "batches": [
                {
                    "batchId": "trash_42",
                    "reason": "undo",
                    "rowCount": 4,
                    "label": "some old prompt"
                }
            ]
        }
    })));
    let list_notice = list_resp
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("list notice");
    assert!(list_notice.text.contains("[1] trash_42"));
    assert!(list_notice.text.contains("some old prompt"));

    let restore_effs = core.handle(Input::Line("/trash restore 1".into()));
    let (restore_id, restore_params) = restore_effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, params } if method == "_honk/trash/restore" => {
                Some((*id, params.clone()))
            }
            _ => None,
        })
        .expect("should send _honk/trash/restore");
    assert_eq!(restore_params["batchId"], "trash_42");
    let restore_resp = core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": restore_id,
        "result": {
            "batchId": "trash_42",
            "restored": 4,
            "skipped": 0,
            "reordered": false
        }
    })));
    let restore_notice = restore_resp
        .iter()
        .find_map(|e| match e {
            Effect::Notice(n) => Some(n),
            _ => None,
        })
        .expect("restore notice");
    assert_eq!(
        restore_notice.text,
        "restored trash batch trash_42 (4 msgs)"
    );
}

#[test]
fn server_compacting_lifecycle_and_steer_allowed() {
    let (mut core, _) = new_test_core();
    assert!(!core.is_compacting());

    // Send prompt -> activeRunId -> compacting:true -> steer still works -> compacting:false -> activeRunId:null
    let effects = core.handle(Input::Line("hello".into()));
    let (req_id, crid) = effects
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, params } if method == "session/prompt" => Some((
                id,
                params["_meta"]["honk"]["client_req_id"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            )),
            _ => None,
        })
        .expect("prompt request");

    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "m_u1",
                "content": { "type": "text", "text": "hello" },
                "_meta": { "honk": { "source": { "client_req_id": crid } } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": "run_fold_1" } }
            }
        }
    })));
    assert!(!core.is_compacting());

    // Fold starts
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "compacting": true } }
            }
        }
    })));
    assert!(core.is_compacting());

    // Unlike local /compact, a rolling-memory fold is a normal turn, so steering still works
    let steer_effs = core.handle(Input::Line("actually do X".into()));
    assert!(
        steer_effs.iter().any(|e| matches!(
            e,
            Effect::Request { method, .. } if method == "_goose/unstable/session/steer"
        )),
        "steering during server rolling-memory fold must not be blocked like /compact"
    );

    // Fold ends
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "compacting": false } }
            }
        }
    })));
    assert!(!core.is_compacting());

    // Turn ends normally
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "activeRunId": null } }
            }
        }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": { "stopReason": "end_turn" }
    })));
    assert!(!core.is_compacting());
}

#[test]
fn server_compacting_implicit_false_on_run_end_reset_disconnect_and_prompt_reply() {
    let compacting_true = || {
        Input::Frame(json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "update": {
                    "sessionUpdate": "session_info_update",
                    "_meta": { "goose": { "compacting": true } }
                }
            }
        }))
    };

    // 1. Cleared by activeRunId: null
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "activeRunId": "r1" } } } }
    })));
    core.handle(compacting_true());
    assert!(core.is_compacting());
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "activeRunId": null } } } }
    })));
    assert!(!core.is_compacting());

    // 2. Cleared by _honk/reset
    let (mut core, _) = new_test_core();
    core.handle(compacting_true());
    assert!(core.is_compacting());
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/reset",
        "params": {}
    })));
    assert!(!core.is_compacting());

    // 3. Cleared by disconnect
    let (mut core, _) = new_test_core();
    core.handle(compacting_true());
    assert!(core.is_compacting());
    core.handle(Input::Disconnected);
    assert!(!core.is_compacting());

    // 4. Cleared by prompt reply (even if activeRunId:null and compacting:false were missed)
    let (mut core, _) = new_test_core();
    let effects = core.handle(Input::Line("hi".into()));
    let req_id = effects
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/prompt" => Some(id),
            _ => None,
        })
        .unwrap();
    core.handle(compacting_true());
    assert!(core.is_compacting());
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": { "stopReason": "end_turn" }
    })));
    assert!(!core.is_compacting());

    // 5. Busy error on our prompt must NOT clear a foreign turn's server_compacting
    let (mut core, _) = new_test_core();
    let effects = core.handle(Input::Line("race".into()));
    let req_id = effects
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/prompt" => Some(id),
            _ => None,
        })
        .unwrap();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "activeRunId": "foreign_r" } } } }
    })));
    core.handle(compacting_true());
    assert!(core.is_compacting());
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": { "code": -32000, "message": "session already has active run: foreign_r" }
    })));
    assert!(
        core.is_compacting(),
        "busy error means foreign run is still compacting"
    );
}

#[test]
fn server_compacting_replay_without_prior_true_and_mid_fold_attach() {
    // False without prior true is a clean no-op
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "update": {
                "sessionUpdate": "session_info_update",
                "_meta": { "goose": { "compacting": false } }
            }
        }
    })));
    assert!(!core.is_compacting());

    // Mid-fold attach: replay delivers activeRunId + compacting:true + replay_done
    let mut core = ChatCore::new("s1".into(), ChatOpts::default(), Instant::now());
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/reset",
        "params": {}
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "activeRunId": "r_mid" } } } }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "compacting": true } } } }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "epoch": 1, "seq": 2 }
    })));
    assert!(core.is_compacting());

    // Live compacting:false clears it
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "compacting": false } } } }
    })));
    assert!(!core.is_compacting());
}

#[test]
fn server_compacting_edge_cases_new_run_cursor_reconnect_and_local_compact() {
    // 1. A new activeRunId (without seeing null for the prior run) clears server_compacting
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "activeRunId": "r1" } } } }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "compacting": true } } } }
    })));
    assert!(core.is_compacting());
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "activeRunId": "r2" } } } }
    })));
    assert!(
        !core.is_compacting(),
        "new activeRunId must clear stale server_compacting from prior run"
    );

    // 2. Cursor-resume reconnect mid-fold (disconnect -> replay_done with no _honk/reset):
    // fails safe to false per the disconnect = implicit false contract, and a subsequent
    // live compacting:false is a clean no-op.
    let (mut core, _) = new_test_core();
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "activeRunId": "r_cur" } } } }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "compacting": true } } } }
    })));
    assert!(core.is_compacting());
    core.handle(Input::Disconnected);
    assert!(!core.is_compacting());
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "_honk/replay_done",
        "params": { "epoch": 1, "seq": 5 }
    })));
    assert!(!core.is_compacting());
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "compacting": false } } } }
    })));
    assert!(!core.is_compacting());

    // 3. Local /compact running alongside a server compacting:false keeps is_compacting() true
    // until the /compact turn itself finishes.
    let (mut core, _) = new_test_core();
    let effs = core.handle(Input::Line("/compact".into()));
    let req_id = effs
        .iter()
        .find_map(|e| match e {
            Effect::Request { id, method, .. } if method == "session/prompt" => Some(id),
            _ => None,
        })
        .expect("/compact sends session/prompt");
    assert!(core.is_compacting());
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "compacting": true } } } }
    })));
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": { "update": { "sessionUpdate": "session_info_update", "_meta": { "goose": { "compacting": false } } } }
    })));
    assert!(
        core.is_compacting(),
        "local /compact must stay compacting after server compacting:false"
    );
    core.handle(Input::Frame(json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "result": { "stopReason": "end_turn" }
    })));
    assert!(!core.is_compacting());
}

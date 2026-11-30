//! Controller helpers that need no Substrate server.

use rax_api::v1alpha1::WorkspaceSpec;
use rax_server::controller::{is_task_template, needs_prewarm_snapshot, task_template_name};
use std::collections::BTreeMap;

#[test]
fn template_names_follow_the_spec() {
    let env = BTreeMap::from([("A".to_owned(), "1".to_owned())]);
    let a = task_template_name("t", "img", &env);
    assert!(is_task_template("t", &a), "{a}");
    assert_eq!(a, task_template_name("t", "img", &env));
    assert_ne!(a, task_template_name("t", "img2", &env));
    assert_ne!(a, task_template_name("t", "img", &BTreeMap::new()));
}

#[test]
fn template_pattern() {
    assert!(is_task_template("t", "t-tmpl-0123abcd"));
    assert!(!is_task_template("t", "t-tmpl-0123ABCD"));
    assert!(!is_task_template("t", "t-tmpl-0123abc"));
    assert!(!is_task_template("t", "t-other-tmpl-0123abcd"));
    assert!(!is_task_template("t", "tt-tmpl-0123abcd"));
    assert!(!is_task_template("t.x", "tax-tmpl-0123abcd"));
}

#[test]
fn snapshots_are_needed_only_for_work() {
    assert!(!needs_prewarm_snapshot(None));
    assert!(!needs_prewarm_snapshot(Some(&WorkspaceSpec::default())));
    assert!(!needs_prewarm_snapshot(Some(&WorkspaceSpec {
        mcp: Some(Default::default()),
        ..Default::default()
    })));
    assert!(!needs_prewarm_snapshot(Some(&WorkspaceSpec {
        profile: Some(Default::default()),
        ..Default::default()
    })));
    assert!(needs_prewarm_snapshot(Some(&WorkspaceSpec {
        profile: Some(rax_api::v1alpha1::Profile {
            image: "img".into(),
            ..Default::default()
        }),
        ..Default::default()
    })));
    assert!(needs_prewarm_snapshot(Some(&WorkspaceSpec {
        setup: Some(rax_api::v1alpha1::WorkspaceSetup {
            commands: vec!["true".into()],
            ..Default::default()
        }),
        ..Default::default()
    })));
}

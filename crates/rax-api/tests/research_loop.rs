#![cfg(unix)]

use rax_api::{
    from_yaml, v1alpha1::Task, validate_gateway, validate_task, validate_task_size,
    validate_workspace,
};
use std::{fs, process::Command};

#[test]
fn research_loop_manifests() {
    let dir = tempfile::tempdir().unwrap();
    // Exercise the real renderer with a full-size winner and a tied second round.
    let status = Command::new("bash")
        .current_dir(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../examples/research-loop"
        ))
        .env("OUT_DIR", dir.path())
        .env("MAX_ROUNDS", "2")
        .env("CANDIDATES", "1")
        .env("AX_CONTEXT", "")
        .env("TASK_TIMEOUT", "5")
        .arg("-c")
        .arg(
            r#"
rax() {
  case "$1" in
    create) cp "$3" "$OUT_DIR/" ;;
    describe) echo 'Phase: Ready' ;;
    delete|resume) return 0 ;;
    ssh)
      case "$4:$5" in
        test:-f) return 0 ;;
        cat:*/result) if [[ "$2" == *-r0-score ]]; then echo SCORE=1.4; else echo SCORE=1.2; fi ;;
        cat:*/solver.py) printf '%08192d' "${2:15:1}" ;;
        cat:*/summary.txt) echo 'improved 🦀' ;;
        cat:*/agent-exit) echo 0 ;;
      esac ;;
    *) return 1 ;;
  esac
}
source ./run.sh
"#,
        )
        .status()
        .unwrap();
    assert!(status.success());
    let read = |name: &str| fs::read_to_string(dir.path().join(name)).unwrap();
    validate_gateway(&from_yaml(&read("gateway.yaml")).unwrap()).unwrap();
    validate_workspace(&from_yaml(&read("workspace.yaml")).unwrap()).unwrap();
    for name in ["r0-score", "r1-c1", "r1-c1-score", "r2-c1", "r2-c1-score"] {
        let yaml = read(&format!("research-loop-{name}.yaml"));
        let task: Task = from_yaml(&yaml).unwrap();
        validate_task(&task).unwrap();
        validate_task_size(&task).unwrap();
        let spec = task.spec.unwrap();
        assert_eq!(spec.gateway.is_none(), name.ends_with("-score"));
        if name == "r2-c1" {
            assert!(yaml.contains("improved 🦀"));
            assert_eq!(
                spec.env
                    .iter()
                    .find(|e| e.name == "BEST_SOLVER_B64")
                    .unwrap()
                    .value
                    .len(),
                10924
            );
        }
    }
    let results = read("results.tsv");
    assert!(results.contains("1\tc1\t1.2\tkeep"));
    assert!(results.contains("2\tc1\t1.2\tdiscard"));
}

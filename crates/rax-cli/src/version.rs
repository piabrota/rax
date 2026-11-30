//! The RAX release a binary was built from.

/// The release this binary was built from, set at build time with
/// `RAX_VERSION`. Any other build reports `dev`.
pub const VERSION: &str = match option_env!("RAX_VERSION") {
    Some(v) => v,
    None => "dev",
};

/// What `rax version` prints.
pub fn string() -> String {
    VERSION.to_owned()
}

//! Rebuilds the crate when a migration is added or edited: `sqlx::migrate!`
//! embeds the directory at compile time, and Cargo does not otherwise see a
//! new file there.
fn main() {
    println!("cargo:rerun-if-changed=migrations");
}

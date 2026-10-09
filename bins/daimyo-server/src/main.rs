//! Daimyo control-plane server: composes the api, engine and controller roles.
//!
//! Task 0 ships the binary skeleton; the real CLI arrives with Task 12.
#![warn(missing_docs)]

/// Prints the usage line for the server binary.
fn main() {
    println!("usage: daimyo-server --roles <api,engine,controller> [--config <file>] [--migrate]");
}

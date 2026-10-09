//! Localhost credential proxy injected into every run pod.
//!
//! Task 0 ships the binary skeleton; the proxy itself arrives with Task 4.
#![warn(missing_docs)]

/// Prints the usage line for the sidecar binary.
fn main() {
    println!("usage: daimyo-sidecar [--grants /grants/grants.json]");
}

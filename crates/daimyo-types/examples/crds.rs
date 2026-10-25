//! Prints every Daimyo CRD as YAML (`---`-separated, like `daimyo-server crds`).
//!
//! Exists so the chart's `crds/*.yaml` can be regenerated from `daimyo-types`
//! alone, without building the server (which pulls the whole workspace):
//!
//! ```sh
//! scripts/remote.sh cargo run -q -p daimyo-types --example crds > /tmp/crds.yaml
//! ```
//!
//! The contract: this enumerates exactly the resources `daimyo-server crds`
//! (bins/daimyo-server/src/wiring.rs: `crds_yaml`) prints. Keep both lists in
//! sync when a resource is added.

use daimyo_types::crd::{
    Agent, ConfigBundle, Org, Policy, Project, SandboxClass, Schedule, Workflow,
};
use kube::CustomResourceExt;

fn main() {
    for crd in [
        Org::crd(),
        Project::crd(),
        Agent::crd(),
        ConfigBundle::crd(),
        SandboxClass::crd(),
        Workflow::crd(),
        Policy::crd(),
        Schedule::crd(),
    ] {
        println!(
            "{}---",
            serde_yaml::to_string(&crd).expect("CRD serializes")
        );
    }
}

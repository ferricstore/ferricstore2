//! The image members in containers run in (ADR-045): Ubuntu 24.04, pinned
//! by digest, whose C library is the one CI's Linux host builds the node
//! against, with libfaketime, which shifts a member's clock (step 4), and
//! nftables, which drops traffic between members (step 9). Each package is
//! at a pinned version of the release's own, which its archive keeps. It is
//! built once on each machine.

use std::io::Write as _;
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use crate::TestResult;
use crate::clocks::LIBRARY;
use crate::containers::docker;

/// What the image is made from.
const BASE: &str = "ubuntu@sha256:b70dd3c4c01054b2d52f59986b17a9b070612a0a8eee1bc8a8dde885bd120e18";

/// Ubuntu 24.04's packages the image installs, with their versions.
const PACKAGES: [(&str, &str); 3] = [
    ("libfaketime", "0.9.10-2.1"),
    ("nftables", "1.0.9-1build1"),
    ("libnftables1", "1.0.9-1build1"),
];

/// The image's name, which names what it is made from and each package's
/// version: a new one of any is a new image.
pub(crate) fn name() -> String {
    let digest = BASE.rsplit(':').next().unwrap_or(BASE);
    let short: String = digest.chars().take(12).collect();
    let versions: Vec<String> = PACKAGES
        .iter()
        .map(|(package, version)| format!("{package}-{version}"))
        .collect();
    format!("wf-histories-member:{short}-{}", versions.join("-"))
}

/// What the image is built from: its base and the packages, libfaketime
/// linked where the nodes preload it.
fn recipe() -> String {
    let packages: Vec<String> = PACKAGES
        .iter()
        .map(|(package, version)| format!("{package}={version}"))
        .collect();
    format!(
        "FROM {BASE}\n\
         RUN apt-get update \\\n\
         && apt-get install --yes --no-install-recommends {} \\\n\
         && rm -rf /var/lib/apt/lists/* \\\n\
         && ln -s \"$(dpkg -L libfaketime | grep '/libfaketime.so.1$')\" {LIBRARY}\n",
        packages.join(" ")
    )
}

/// Builds the image unless Docker has it, three tries at most: the
/// registry or the packages' archive may be busy.
pub(crate) fn ready() -> TestResult {
    let image = name();
    if docker(&["image", "inspect", "--format", "{{.Id}}", &image]).is_ok() {
        return Ok(());
    }
    let recipe = recipe();
    let mut why = String::new();
    for _try in 0..3 {
        match fed(&["build", "--quiet", "--tag", &image, "-"], &recipe) {
            Ok(_) => return Ok(()),
            Err(error) => why = error.to_string(),
        }
        thread::sleep(Duration::from_secs(5));
    }
    Err(format!("could not build {image}: {why}").into())
}

/// Runs `docker` with `args`, `input` on its standard input: what it
/// printed, or why it failed.
fn fed(args: &[&str], input: &str) -> TestResult<String> {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    // Dropped once written, which ends the input.
    child
        .stdin
        .take()
        .ok_or("no input")?
        .write_all(input.as_bytes())?;
    let output = child.wait_with_output()?;
    if output.status.success() {
        return Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned());
    }
    Err(format!(
        "docker {}: {}: {}",
        args.join(" "),
        output.status,
        String::from_utf8_lossy(&output.stderr).trim()
    )
    .into())
}

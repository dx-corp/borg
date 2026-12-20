//! The pinned actions-runner release and its checksums.
//!
//! The values below are the SHA-256 digests published in the
//! `actions/runner` v2.339.1 release notes and were re-computed from the
//! downloaded tarballs. To update, change the version and every digest
//! together. The release workflow writes these pins into the update manifest
//! (`borg drone runner-pins`), which is how enrolled drones get them.

pub const RUNNER_VERSION: &str = "2.339.1";

/// One downloadable runner tarball.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunnerPin {
    pub version: String,
    /// Platform part of the asset name, e.g. `linux-x64`.
    pub platform: String,
    pub sha256: String,
}

const TABLE: [(&str, &str, &str, &str); 4] = [
    (
        "linux",
        "x86_64",
        "linux-x64",
        "54f810059f43463d2caf9d57fec2fc04fab8f57fd207c6d77be57ff7f07ba11f",
    ),
    (
        "linux",
        "aarch64",
        "linux-arm64",
        "e281e58381a03c67a5f4387b0323ac57c879e24872a46e14570b1ef0690f49d0",
    ),
    (
        "macos",
        "x86_64",
        "osx-x64",
        "f959dbe3ace5e5a606cddbdd3ea71f0fedaffcb9b65e1d1e12732a4282287c35",
    ),
    (
        "macos",
        "aarch64",
        "osx-arm64",
        "7858ee3f0b31047857e4d2a5ab1858ac57dc585152033cc3c806434376826962",
    ),
];

/// Every pinned digest by asset platform (`linux-x64`, `osx-arm64`, ...).
pub(crate) fn digests() -> impl Iterator<Item = (&'static str, &'static str)> {
    TABLE.iter().map(|(_, _, platform, sha)| (*platform, *sha))
}

/// The pin for a host, by `std::env::consts` OS and architecture.
pub fn pin_for(os: &str, arch: &str) -> Option<RunnerPin> {
    TABLE
        .iter()
        .find(|(o, a, _, _)| *o == os && *a == arch)
        .map(|(_, _, platform, sha)| RunnerPin {
            version: RUNNER_VERSION.to_owned(),
            platform: (*platform).to_owned(),
            sha256: (*sha).to_owned(),
        })
}

impl RunnerPin {
    pub fn filename(&self) -> String {
        format!("actions-runner-{}-{}.tar.gz", self.platform, self.version)
    }

    pub fn url(&self) -> String {
        format!(
            "https://github.com/actions/runner/releases/download/v{}/{}",
            self.version,
            self.filename()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_supported_host_has_a_well_formed_pin() {
        for (os, arch) in [
            ("linux", "x86_64"),
            ("linux", "aarch64"),
            ("macos", "x86_64"),
            ("macos", "aarch64"),
        ] {
            let pin = pin_for(os, arch).unwrap();
            assert_eq!(pin.sha256.len(), 64);
            assert!(
                pin.sha256
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            );
        }
        assert!(pin_for("windows", "x86_64").is_none());
    }

    #[test]
    fn url_matches_the_release_asset_name() {
        let pin = pin_for("linux", "x86_64").unwrap();
        assert_eq!(
            pin.url(),
            "https://github.com/actions/runner/releases/download/v2.339.1/actions-runner-linux-x64-2.339.1.tar.gz"
        );
    }
}

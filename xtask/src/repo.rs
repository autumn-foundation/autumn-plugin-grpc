//! The tasks of this repository. Each CI step runs one of them.

use crate::{SELF_CHECK, Step, Task};

/// The tasks, in the order of `cargo xtask list`.
pub const TASKS: &[Task] = &[
    Task {
        name: "fmt",
        about: "Check the format of each crate.",
        steps: &[Step::Cargo(&["fmt", "--all", "--check"])],
    },
    Task {
        name: "clippy",
        about: "Lint each target with each feature set (none, tls, multiplex, client and their mixes), warnings denied.",
        steps: &[
            Step::Cargo(&[
                "clippy",
                "--locked",
                "--all-targets",
                "--features",
                "",
                "--",
                "-D",
                "warnings",
            ]),
            Step::Cargo(&[
                "clippy",
                "--locked",
                "--all-targets",
                "--features",
                "tls",
                "--",
                "-D",
                "warnings",
            ]),
            Step::Cargo(&[
                "clippy",
                "--locked",
                "--all-targets",
                "--features",
                "multiplex",
                "--",
                "-D",
                "warnings",
            ]),
            Step::Cargo(&[
                "clippy",
                "--locked",
                "--all-targets",
                "--features",
                "client",
                "--",
                "-D",
                "warnings",
            ]),
            Step::Cargo(&[
                "clippy",
                "--locked",
                "--all-targets",
                "--features",
                "tls,client",
                "--",
                "-D",
                "warnings",
            ]),
            Step::Cargo(&[
                "clippy",
                "--locked",
                "--all-targets",
                "--features",
                "multiplex,client",
                "--",
                "-D",
                "warnings",
            ]),
            Step::Cargo(&[
                "clippy",
                "--locked",
                "--all-targets",
                "--features",
                "tls,multiplex,client",
                "--",
                "-D",
                "warnings",
            ]),
        ],
    },
    Task {
        name: "self-check",
        about: "Lint and test the xtask crate: the task table and the CI guards.",
        steps: SELF_CHECK,
    },
    Task {
        name: "test",
        about: "Run the tests with each feature set.",
        steps: &[
            Step::Cargo(&["test", "--locked"]),
            Step::Cargo(&["test", "--locked", "--features", "tls"]),
            Step::Cargo(&["test", "--locked", "--features", "multiplex"]),
            Step::Cargo(&["test", "--locked", "--features", "tls,multiplex"]),
            Step::Cargo(&["test", "--locked", "--features", "client"]),
            Step::Cargo(&["test", "--locked", "--features", "tls,multiplex,client"]),
        ],
    },
    Task {
        name: "doc",
        about: "Build the API docs with warnings denied.",
        steps: &[Step::CargoEnv(
            &[("RUSTDOCFLAGS", "-D warnings")],
            &[
                "doc",
                "--locked",
                "--no-deps",
                "--features",
                "tls,multiplex,client",
            ],
        )],
    },
    Task {
        name: "msrv",
        about: "Check the crate on the MSRV toolchain (1.97.0), with no features and with all.",
        steps: &[
            Step::Toolchain("1.97.0", &["check", "--locked"]),
            Step::Toolchain(
                "1.97.0",
                &["check", "--locked", "--features", "tls,multiplex,client"],
            ),
        ],
    },
    Task {
        name: "coverage",
        about: "Run the tests with all features and coverage. Fail under 85% of the lines.",
        steps: &[Step::Cargo(&[
            "llvm-cov",
            "--locked",
            "--features",
            "tls,multiplex,client",
            "--fail-under-lines",
            "85",
            "--summary-only",
        ])],
    },
    Task {
        name: "pre-commit",
        about: "Run fmt, then clippy and the tests with all features. The git hook runs this task.",
        steps: &[
            Step::Task("fmt"),
            Step::Cargo(&[
                "clippy",
                "--locked",
                "--all-targets",
                "--features",
                "tls,multiplex,client",
                "--",
                "-D",
                "warnings",
            ]),
            Step::Cargo(&[
                "test",
                "--locked",
                "--quiet",
                "--features",
                "tls,multiplex,client",
            ]),
        ],
    },
];

/// The tasks of `cargo xtask ci`, in the order of the CI jobs.
pub const CI: &[&str] = &[
    "fmt",
    "clippy",
    "self-check",
    "test",
    "doc",
    "msrv",
    "coverage",
];

/// The tasks that only run locally. CI does not run them.
pub const LOCAL: &[&str] = &["pre-commit"];

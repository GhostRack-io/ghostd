use ghostd_client::{NOT_INSTALLED, NOT_INSTALLED_STATUS, remote_command};

/// The command is a constant but for the label: the candidates in order,
/// the label after `--client`, and the not-installed answer.
#[test]
fn the_command_is_the_fixed_candidate_list() {
    assert_eq!(
        remote_command("ghost"),
        concat!(
            "sh -c 'for g in /run/current-system/sw/bin/ghostd ",
            r#""$HOME/.local/bin/ghostd" /usr/local/bin/ghostd "#,
            r#""$HOME/.nix-profile/bin/ghostd" "${XDG_STATE_HOME:-$HOME/.local/state}/nix/profile/bin/ghostd"; "#,
            r#"do [ -x "$g" ] && exec "$g" stdio --client ghost; done; "#,
            r#"echo "ghostd is not installed" >&2; exit 127'"#,
        )
    );
    assert!(remote_command("backend").contains("stdio --client backend;"));
}

/// Single quotes only, around the script, and no backslashes, so any login
/// shell passes it to `sh` unchanged.
#[test]
fn any_login_shell_passes_it_unchanged() {
    let command = remote_command("ghost");
    assert_eq!(command.matches('\'').count(), 2);
    assert!(!command.contains('\\'));
    assert!(command.contains(NOT_INSTALLED));
    assert!(command.ends_with(&format!("exit {NOT_INSTALLED_STATUS}'")));
}

#[test]
#[should_panic(expected = "client label")]
fn a_label_with_a_quote_is_refused() {
    let _ = remote_command("x'; id; '");
}

#[test]
#[should_panic(expected = "client label")]
fn an_empty_label_is_refused() {
    let _ = remote_command("");
}

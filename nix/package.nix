{ lib, rustPlatform, src }:

rustPlatform.buildRustPackage {
  pname = "ghostd";
  version = (builtins.fromTOML (builtins.readFile ../Cargo.toml)).workspace.package.version;
  inherit src;

  cargoLock.lockFile = ../Cargo.lock;
  cargoBuildFlags = [ "--bin" "ghostd" ];

  # The regular CI jobs run the workspace tests, including the SSH fixture.
  doCheck = false;

  meta = {
    description = "Daemon for running commands and jobs over an existing SSH connection";
    homepage = "https://github.com/GhostRack-io/ghostd";
    license = with lib.licenses; [ mit asl20 ];
    mainProgram = "ghostd";
    platforms = lib.platforms.linux;
  };
}

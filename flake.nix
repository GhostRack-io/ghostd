{
  description = "The GhostRack instance daemon";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";

  outputs =
    { self, nixpkgs }:
    {
      packages = nixpkgs.lib.genAttrs [ "x86_64-linux" "aarch64-linux" ] (system: {
        ghostd = nixpkgs.legacyPackages.${system}.callPackage ./nix/package.nix { src = self; };
      });
    };
}

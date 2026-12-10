{
  description = "MIT 6.824 (2020) GOPATH-mode development environment";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "x86_64-darwin" "aarch64-darwin" ];
      forAllSystems = f:
        nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in {
      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [ gcc gnumake ];

          shellHook = ''
            export GO111MODULE=off
            export GOTOOLCHAIN=local
            export CGO_ENABLED=1

            echo "6.824 dev shell: $(go version)"
            echo "GO111MODULE=$GO111MODULE"
            echo "GOPATH=$GOPATH"
          '';
        };
      });
    };
}

{ inputs, ... }:
{
  perSystem = { pkgs, self', ... }: {
    packages.read-observer = pkgs.buildGoModule {
      pname = "read-observer";
      version = "0.1.0";
      src = inputs.self;
      vendorHash = inputs.self.lib.vendorHash;
      subPackages = [ "cmd/read-observer" ];
      env.CGO_ENABLED = 0;
      ldflags = [ "-s" "-w" ];
      checkPhase = ''
        runHook preCheck
        go test ./cmd/read-observer
        runHook postCheck
      '';
      meta = {
        description = "Measure duplicate verification reads across Terrarium daemons";
        mainProgram = "read-observer";
        license = pkgs.lib.licenses.mit;
        platforms = pkgs.lib.platforms.unix;
      };
    };
    checks.read-observer = self'.packages.read-observer;
    devShells.read-observer = self'.devShells.default;
  };
}

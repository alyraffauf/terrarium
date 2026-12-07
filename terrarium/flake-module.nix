{ inputs, ... }:
{
  perSystem = { pkgs, self', ... }: {
    packages.terrarium = pkgs.buildGoModule {
      pname = "terrarium";
      version = "0.1.0";
      src = inputs.self;
      vendorHash = inputs.self.lib.vendorHash;
      subPackages = [ "cmd/terrarium" ];
      env.CGO_ENABLED = 0;
      ldflags = [ "-s" "-w" ];
      checkPhase = ''
        runHook preCheck
        go test ./terrarium/... ./cmd/terrarium/... ./palustre/...
        runHook postCheck
      '';
      meta = {
        description = "Unified single-process Bluesky moderation list daemon";
        mainProgram = "terrarium";
        license = pkgs.lib.licenses.mit;
        platforms = pkgs.lib.platforms.unix;
      };
    };
    checks.terrarium = self'.packages.terrarium;
    devShells.terrarium = self'.devShells.default;
  };
}

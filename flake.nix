{
  description = "distgvx: a distributed application kernel - process-level distribution with one filesystem view";

  inputs = {
    # Unstable channel tarball, as requested. Run `nix flake lock` to pin it.
    nixpkgs.url = "https://nixos.org/channels/nixpkgs-unstable/nixexprs.tar.zst";

    # gvx (gVisor Everywhere) is the user-space kernel that runs the processes.
    # It is not a flake, so it comes in as plain source. Local patches in
    # ./patches/gvx are applied on top with `applyPatches`.
    gvx = {
      url = "github:gfire-sigs/gvx";
      flake = false;
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      gvx,
    }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];

      # One hash: the vendor tree does not depend on the target architecture.
      vendorHash = "sha256-Nx0Z501a7UIS7tOGH5WqwhRfITf7zDc/Eb6QtH31pPQ=";
      eachSystem = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});

      # Every patches/gvx/*.patch, in file name order. Empty is valid.
      # `builtins.path` copies the directory to the store, so the patch files
      # are real build inputs. Without this the paths point at the flake source
      # and the patch step cannot find them.
      gvxPatches =
        pkgs:
        let
          lib = pkgs.lib;
          dir = builtins.path {
            path = ./patches/gvx;
            name = "gvx-patches";
          };
          names = builtins.attrNames (builtins.readDir dir);
        in
        map (name: dir + "/${name}") (builtins.filter (name: lib.hasSuffix ".patch" name) names);

      # The gvx source that distgvx is built against: upstream plus patches/gvx.
      gvxSrcFor =
        pkgs:
        pkgs.applyPatches {
          name = "gvx-patched-src";
          src = gvx;
          patches = gvxPatches pkgs;
        };

      # distgvx, built against the patched gvx source. The vendor tree comes
      # from the fixed-output derivation (one hash, upstream gvx), and the
      # patched source replaces the vendored gvx directory before the build.
      # This keeps the fixed-output derivation free of store references.
      distgvxFor =
        pkgs: extra:
        pkgs.buildGoModule (
          {
            pname = "distgvx";
            version = "0.2.0";
            src = self;
            inherit vendorHash;
            preBuild = ''
              # The vendor fetch derivation inherits preBuild but has no vendor
              # directory yet; only patch the vendor tree in the real build.
              if [ -d vendor ]; then
                chmod -R u+w vendor
                rm -rf vendor/z.gfire.dev/gvx
                cp -r --no-preserve=mode ${gvxSrcFor pkgs} vendor/z.gfire.dev/gvx
              fi
            '';
            # The macOS hvf backend needs the Hypervisor.framework entitlement.
            # gvx can self-sign a temporary copy, but signing the installed
            # binary avoids the re-exec and the extra copy.
            nativeBuildInputs = pkgs.lib.optional pkgs.stdenv.hostPlatform.isDarwin pkgs.darwin.sigtool;
            postFixup = pkgs.lib.optionalString pkgs.stdenv.hostPlatform.isDarwin ''
              if [ -e $out/bin/distgvx ]; then
                codesign --force --sign - \
                  --entitlements ${gvxSrcFor pkgs}/entitlements.plist \
                  $out/bin/distgvx
              fi
            '';
            meta = {
              description = "Coordinator, node agent and CLI for process-level distribution";
              mainProgram = "distgvx";
              license = pkgs.lib.licenses.mit;
            };
          }
          // extra
        );
    in
    {
      packages = eachSystem (
        pkgs:
        rec {
          distgvx = distgvxFor pkgs {
            subPackages = [ "cmd/distgvx" ];
            ldflags = [
              "-s"
              "-w"
            ];
          };

          default = distgvx;

          # gvx source with the local patch series applied.
          gvx-src = gvxSrcFor pkgs;

        }
        // pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
          # RISC-V 64-bit cross build. gvx has no RISC-V guest backend, so this
          # binary runs processes with -runtime=host only. The coordinator and
          # the CLI are complete. There is no 32-bit RISC-V target: Go has no
          # linux/riscv32 port at all.
          distgvx-riscv64 =
            (pkgs.pkgsCross.riscv64.buildGoModule {
              pname = "distgvx";
              version = "0.2.0";
              src = self;
              subPackages = [ "cmd/distgvx" ];
              inherit vendorHash;
              ldflags = [
                "-s"
                "-w"
              ];
              meta = {
                description = "distgvx for riscv64 (host runtime only)";
                mainProgram = "distgvx";
                license = pkgs.lib.licenses.mit;
              };
            }).overrideAttrs
              (old: {
                # gvx is excluded on riscv64, so the binary is pure Go.
                env = (old.env or { }) // {
                  CGO_ENABLED = "0";
                };
              });
        }
      );

      devShells = eachSystem (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            go
            gopls
            gotools
            go-tools
            golangci-lint
            nixfmt
            git
            jq
            curl
            socat
            gdb
          ];
          shellHook = ''
            echo "distgvx dev shell: go $(go version | cut -d' ' -f3)"
            echo "  go build ./...           build all packages"
            echo "  go run ./cmd/distgvx -h  run the CLI"
            echo "  nix develop .#gvx        develop against the patched gvx tree"
          '';
        };

        # Develop against the patched gvx source: `go mod edit -replace`.
        gvx = pkgs.mkShell {
          packages = with pkgs; [
            go
            gopls
            gotools
            git
          ];
          shellHook = ''
            export DISTGVX_GVX_SRC=${self.packages.${pkgs.stdenv.hostPlatform.system}.gvx-src}
            echo "patched gvx source: $DISTGVX_GVX_SRC"
            echo "point this module at it with:"
            echo "  go mod edit -replace z.gfire.dev/gvx=\$DISTGVX_GVX_SRC"
          '';
        };
      });

      formatter = eachSystem (pkgs: pkgs.nixfmt);

      apps = eachSystem (pkgs: {
        default = {
          type = "app";
          program = "${self.packages.${pkgs.stdenv.hostPlatform.system}.distgvx}/bin/distgvx";
        };
      });

      overlays.default = final: prev: {
        distgvx = self.packages.${final.stdenv.hostPlatform.system}.distgvx;
      };

      nixosModules.default = import ./nix/module.nix { distgvxFlake = self; };
      nixosModules.distgvx = self.nixosModules.default;

      darwinModules.default = import ./nix/darwin-module.nix { distgvxFlake = self; };
      darwinModules.distgvx = self.darwinModules.default;

      checks = eachSystem (
        pkgs:
        {
          package = self.packages.${pkgs.stdenv.hostPlatform.system}.distgvx;

          # `nix flake check` runs the Go unit tests.
          go-tests = distgvxFor pkgs {
            pname = "distgvx-tests";
            doCheck = false;
            # The tests use httptest on localhost; the macOS sandbox denies a
            # loopback bind unless the build opts in.
            __darwinAllowLocalNetworking = true;
            buildPhase = ''
              runHook preBuild
              go test ./...
              runHook postBuild
            '';
            installPhase = ''
              mkdir -p $out
              touch $out/ok
            '';
          };
        }
        // pkgs.lib.optionalAttrs pkgs.stdenv.hostPlatform.isLinux {
          # Two NixOS machines that run the module. Needs KVM on the builder.
          nixos-module = pkgs.testers.runNixOSTest (
            import ./nix/vm-test.nix { module = self.nixosModules.default; }
          );

          # The unit tests that come with patches/gvx. `go test ./...` for
          # distgvx never builds them, because gvx is vendored and its tests are
          # dropped. Run the patched gvx tests here, so `nix flake check` covers
          # the patch series. Only the tests of the touched code run: the rest
          # of the suite needs /dev/kvm or root.
          gvx-tests =
            let
              src = gvxSrcFor pkgs;
            in
            pkgs.buildGoModule {
              pname = "gvx-tests";
              version = "0.0.0";
              inherit src;
              vendorHash = "sha256-nxT+RIwuSs6rMt3sSfdpelAdO7M7SPhGUjHS9im4R60=";
              doCheck = false;
              buildPhase = ''
                runHook preBuild
                go test -count=1 -v \
                  -run 'Test(ReserveTID|AllocateTID|ClearReservedTID|SequencedOutput|StreamOutWriter|InterpreterLoadOffset)' \
                  ./pkg/gvx/ ./pkg/sentry/kernel/ ./pkg/sentry/loader/
                runHook postBuild
              '';
              installPhase = ''
                mkdir -p $out
                touch $out/ok
              '';
            };
        }
      );
    };
}

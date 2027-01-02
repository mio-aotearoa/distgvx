# nix-darwin module for distgvx on Apple Silicon macOS.
#
# The coordinator and node agents run as launchd daemons. A node uses the gvx
# sandbox with the hvf backend (Apple Hypervisor.framework); the package is
# signed with the hypervisor entitlement. Shared NFS paths can be mounted at
# activation time with mount_nfs. /nix is the local Nix store on macOS.
{ distgvxFlake }:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.distgvx;
  inherit (lib) types;
  system = pkgs.stdenv.hostPlatform.system;

  # macOS mount_nfs options. Unlike Linux, macOS has no local_lock or fsc.
  nfsOptions =
    extra:
    [
      "hard"
      "nfsvers=4"
      "noatime"
    ]
    ++ extra;

  mountShare =
    {
      server,
      export,
      mountpoint,
      options,
    }:
    ''
      if ! /sbin/mount | grep -Fq ${lib.escapeShellArg " on ${mountpoint} "}; then
        mkdir -p ${lib.escapeShellArg mountpoint}
        /sbin/mount_nfs -o ${lib.escapeShellArg (lib.concatStringsSep "," options)} \
          ${lib.escapeShellArg "${server}:${export}"} ${lib.escapeShellArg mountpoint} \
          || echo ${lib.escapeShellArg "warning: distgvx could not mount ${server}:${export} on ${mountpoint}"} >&2
      fi
    '';

  writableShareModule = types.submodule {
    options = {
      server = lib.mkOption {
        type = types.str;
        description = "NFS server host name or IP.";
      };
      export = lib.mkOption {
        type = types.str;
        description = "Exported path on the server.";
      };
      mountpoint = lib.mkOption {
        type = types.str;
        description = "Path on this Mac; identical on every node.";
      };
      options = lib.mkOption {
        type = types.listOf types.str;
        default = [ ];
        description = "Extra mount_nfs options for this share.";
      };
    };
  };

in
{
  options.services.distgvx = {
    enable = lib.mkEnableOption "distgvx, process-level distribution with one filesystem view";

    package = lib.mkOption {
      type = types.package;
      default = distgvxFlake.packages.${system}.distgvx;
      defaultText = lib.literalExpression "distgvxFlake.packages.${system}.distgvx";
    };

    role = lib.mkOption {
      type = types.enum [
        "coordinator"
        "node"
      ];
      default = "node";
      description = "The coordinator owns the process table and allocates PIDs.";
    };

    listen = lib.mkOption {
      type = types.str;
      default = "127.0.0.1:7777";
      description = "Coordinator listen address. Use 0.0.0.0:7777 for a cluster.";
    };

    coordinatorUrl = lib.mkOption {
      type = types.str;
      default = "http://127.0.0.1:7777";
      description = "Coordinator URL that this node connects to.";
    };

    token = lib.mkOption {
      type = types.str;
      default = "";
      description = ''
        Cluster token. Empty means the coordinator generates one into tokenFile.
        A token set here is readable by every user in the Nix store; use
        tokenFile to keep it secret.
      '';
    };

    tokenFile = lib.mkOption {
      type = types.str;
      default = "/var/db/distgvx/token";
      description = "File that holds the cluster token on this Mac.";
    };

    tls = {
      certFile = lib.mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "PEM certificate of the coordinator. It serves https when this is set.";
      };
      keyFile = lib.mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "PEM key of certFile. Use a path outside the Nix store.";
      };
      caFile = lib.mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "PEM file with the CA that this node trusts for an https coordinatorUrl. Null means the system roots.";
      };
    };

    node = {
      name = lib.mkOption {
        type = types.str;
        default =
          if config.networking.hostName != null then config.networking.hostName else "macos-distgvx";
        description = "Node name that the coordinator places processes on.";
      };
      container = lib.mkOption {
        type = types.str;
        default = "default";
        description = "Container name of this agent. One agent is one gvx sandbox.";
      };
      backend = lib.mkOption {
        type = types.str;
        default = "auto";
        description = "gvx execution backend. auto selects hvf on macOS.";
      };
      image = lib.mkOption {
        type = types.str;
        default = "alpine:3.20";
        description = "OCI image of the node sandbox (must match the host architecture: linux/arm64).";
      };
      maxProcs = lib.mkOption {
        type = types.int;
        default = 64;
        description = "Maximum processes that run at once on this node.";
      };
      stateDir = lib.mkOption {
        type = types.str;
        default = "/var/db/distgvx";
        description = "Local state: control token and image layer cache.";
      };
      metaDir = lib.mkOption {
        type = types.str;
        default = "/var/db/distgvx/meta";
        description = "Writable directory for gvx hostfs metadata of read-write shares.";
      };
      shares = lib.mkOption {
        type = types.listOf types.str;
        default = [ "/nix:ro" ];
        example = [
          "/nix:ro"
          "/Users/Shared/workspace:rw"
        ];
        description = ''
          Paths to bind into the sandbox as PATH:ro or PATH:rw. The host path and
          the guest path are the same path. On macOS /nix is the local Nix store.
        '';
      };
    };

    shares = {
      nix = {
        enable = lib.mkEnableOption "a remote read-only Nix store over NFS";
        server = lib.mkOption {
          type = types.str;
          default = "localhost";
          description = "NFS server that exports /nix.";
        };
        export = lib.mkOption {
          type = types.str;
          default = "/nix";
          description = "Exported path of the store.";
        };
        mountpoint = lib.mkOption {
          type = types.str;
          default = "/nix";
          description = "Mount point. Nix requires exactly /nix.";
        };
        options = lib.mkOption {
          type = types.listOf types.str;
          default = [ "ro" ];
          description = "Extra mount_nfs options for the Nix store share.";
        };
      };
      writable = lib.mkOption {
        type = types.listOf writableShareModule;
        default = [ ];
        example = [
          {
            server = "head";
            export = "/srv/workspace";
            mountpoint = "/Users/Shared/workspace";
          }
        ];
        description = "Read-write shared paths, mounted at the same path on every node.";
      };
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = cfg.role != "node" || cfg.node.shares != [ ] || cfg.shares.writable != [ ];
        message = "services.distgvx: a node needs at least one share";
      }
      {
        assertion = !cfg.shares.nix.enable || cfg.shares.nix.mountpoint == "/nix";
        message = "services.distgvx: the Nix store must be mounted at /nix";
      }
      {
        assertion = cfg.token != "" || cfg.role == "node" || cfg.tokenFile != "";
        message = "services.distgvx: the coordinator needs a token or a token file";
      }
      {
        assertion = (cfg.tls.certFile == null) == (cfg.tls.keyFile == null);
        message = "services.distgvx: tls.certFile and tls.keyFile go together";
      }
    ];

    environment.systemPackages = [ cfg.package ];

    # Create the state and metadata directories and mount the NFS shares.
    # nix-darwin runs only a fixed list of activation scripts and ignores other
    # names, so this has to extend one of them. extraActivation runs before the
    # launchd daemons start.
    system.activationScripts.extraActivation.text = ''
      mkdir -p ${lib.escapeShellArg cfg.node.stateDir}
      mkdir -p ${lib.escapeShellArg cfg.node.metaDir}
      mkdir -p ${lib.escapeShellArg (builtins.dirOf cfg.tokenFile)}
    ''
    + lib.optionalString cfg.shares.nix.enable (mountShare {
      inherit (cfg.shares.nix) server export mountpoint;
      options = nfsOptions cfg.shares.nix.options;
    })
    + lib.concatMapStrings (
      share:
      mountShare {
        inherit (share) server export mountpoint;
        options = nfsOptions ([ "rw" ] ++ share.options);
      }
    ) cfg.shares.writable;

    launchd.daemons.distgvx-coordinator = lib.mkIf (cfg.role == "coordinator") {
      command = lib.escapeShellArgs (
        [
          "${cfg.package}/bin/distgvx"
          "serve"
          "-listen"
          cfg.listen
          "-token-file-out"
          cfg.tokenFile
          "-pid-file"
          "/var/db/distgvx/next-pid"
        ]
        ++ lib.optionals (cfg.tls.certFile != null) [
          "-tls-cert"
          cfg.tls.certFile
          "-tls-key"
          cfg.tls.keyFile
        ]
      );
      # Not an argument: every local user can read those with ps.
      environment = lib.mkIf (cfg.token != "") { DISTGVX_TOKEN = cfg.token; };
      serviceConfig = {
        RunAtLoad = true;
        KeepAlive = true;
        WorkingDirectory = "/";
        StandardOutPath = "/var/log/distgvx-coordinator.log";
        StandardErrorPath = "/var/log/distgvx-coordinator.log";
      };
    };

    launchd.daemons.distgvx-node = lib.mkIf (cfg.role == "node") {
      command = lib.escapeShellArgs (
        [
          "${cfg.package}/bin/distgvx"
          "node"
          "-coordinator"
          cfg.coordinatorUrl
          "-name"
          cfg.node.name
          "-container"
          cfg.node.container
          "-backend"
          cfg.node.backend
          "-image"
          cfg.node.image
          "-max-procs"
          (toString cfg.node.maxProcs)
          "-state-dir"
          cfg.node.stateDir
          "-meta-dir"
          cfg.node.metaDir
          "-default-shares=false"
        ]
        # An explicit token wins over a file that may be left from before.
        ++ lib.optionals (cfg.token == "") [
          "-token-file"
          cfg.tokenFile
        ]
        ++ lib.optionals (cfg.tls.caFile != null) [
          "-ca-file"
          cfg.tls.caFile
        ]
        ++ cfg.node.shares
      );
      environment = lib.mkIf (cfg.token != "") { DISTGVX_TOKEN = cfg.token; };
      serviceConfig = {
        RunAtLoad = true;
        KeepAlive = true;
        WorkingDirectory = "/";
        StandardOutPath = "/var/log/distgvx-node.log";
        StandardErrorPath = "/var/log/distgvx-node.log";
      };
    };
  };
}

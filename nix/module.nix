# NixOS module for distgvx.
#
# One coordinator node exports the shared paths; every node mounts them at the
# same absolute paths and starts one gvx sandbox that binds them unchanged.
# /nix is always read-only. Nix needs no coherence protocol because store paths
# are immutable and content-addressed.
{ distgvxFlake }:
{
  config,
  lib,
  pkgs,
  utils,
  ...
}:
let
  cfg = config.services.distgvx;
  inherit (lib) types;
  system = pkgs.stdenv.hostPlatform.system;

  # systemd expands % in Environment=.
  tokenEnvironment.DISTGVX_TOKEN = lib.replaceStrings [ "%" ] [ "%%" ] cfg.token;

  nfsOptions =
    extra:
    [
      "hard"
      "nfsvers=4.2"
      "noatime"
      "_netdev"
    ]
    ++ extra;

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
        description = "Path on this node; identical on every node.";
      };
      options = lib.mkOption {
        type = types.listOf types.str;
        default = [ ];
        description = "Extra NFS mount options for this share.";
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

    openFirewall = lib.mkOption {
      type = types.bool;
      default = false;
      description = ''
        Open the coordinator port of `listen` in the firewall. Nodes on other
        machines need it. Without `tls` the token crosses the network in plain
        text, so open it only on a trusted network then.
      '';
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
      default = "/var/lib/distgvx/token";
      description = ''
        File that holds the cluster token on this machine. The coordinator uses
        the token in it, or writes a new one when the file does not exist. Copy
        it to the same path on every node.
      '';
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
        default = config.networking.hostName;
        description = "Node name that the coordinator places processes on.";
      };
      container = lib.mkOption {
        type = types.str;
        default = "default";
        description = ''
          Container name of this agent. One agent is one gvx sandbox. To run
          several containers on one machine, run several `distgvx node`
          processes with different container names and state directories.
        '';
      };
      backend = lib.mkOption {
        type = types.str;
        default = "auto";
        description = "gvx execution backend: auto, kvm, systrap, hvf or whpx.";
      };
      image = lib.mkOption {
        type = types.str;
        default = "alpine:3.20";
        description = "OCI image of the node sandbox. Pin a digest for reproducible clusters.";
      };
      maxProcs = lib.mkOption {
        type = types.int;
        default = 64;
        description = "Maximum processes that run at once on this node.";
      };
      stateDir = lib.mkOption {
        type = types.str;
        default = "/var/lib/distgvx";
        description = "Local state: control token and image layer cache.";
      };
      metaDir = lib.mkOption {
        type = types.str;
        default = "/var/lib/distgvx/meta";
        description = "Writable directory for gvx hostfs metadata of read-write shares.";
      };
      shares = lib.mkOption {
        type = types.listOf types.str;
        default = [ "/nix:ro" ];
        example = [
          "/nix:ro"
          "/home:rw"
          "/workspace:rw"
        ];
        description = ''
          Paths to bind into the sandbox as PATH:ro or PATH:rw. The host path and
          the guest path are the same path. List only what every node has.
        '';
      };
    };

    shares = {
      nix = {
        enable = lib.mkEnableOption "the shared read-only Nix store over NFS";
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
          default = [
            "ro"
            "local_lock=all"
            "fsc"
          ];
          description = ''
            Extra mount options. local_lock=all is required by Nix on NFS; fsc
            adds the local cache for read-only store paths.
          '';
        };
      };
      writable = lib.mkOption {
        type = types.listOf writableShareModule;
        default = [ ];
        example = [
          {
            server = "head";
            export = "/srv/home";
            mountpoint = "/home";
          }
          {
            server = "head";
            export = "/srv/workspace";
            mountpoint = "/workspace";
          }
        ];
        description = "Read-write shared paths, mounted at the same path on every node.";
      };
    };

    nfsServer = {
      enable = lib.mkEnableOption "the NFS server for the shared paths (coordinator only)";
      clients = lib.mkOption {
        type = types.listOf types.str;
        default = [ ];
        example = [ "10.0.0.0/24" ];
        description = ''
          Machines that may mount the shares: host names, addresses or networks.
          Root on a client is root on the writable shares, because the node
          agents run as root, so list only the nodes.
        '';
      };
      exports = lib.mkOption {
        type = types.str;
        default =
          let
            export =
              path: options:
              "${path} ${lib.concatMapStringsSep " " (c: "${c}(${options})") cfg.nfsServer.clients}\n";
          in
          lib.optionalString (cfg.nfsServer.clients != [ ]) (
            export "/nix" "ro,no_subtree_check,crossmnt"
            + export "/srv/home" "rw,no_subtree_check,no_root_squash"
            + export "/srv/workspace" "rw,no_subtree_check,no_root_squash"
          );
        defaultText = lib.literalMD "`/nix` read-only, `/srv/home` and `/srv/workspace` read-write, for `clients`";
        description = "Contents of /etc/exports.";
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
        assertion = !cfg.nfsServer.enable || cfg.nfsServer.exports != "";
        message = "services.distgvx: set nfsServer.clients to the machines that may mount the shares";
      }
      {
        assertion = (cfg.tls.certFile == null) == (cfg.tls.keyFile == null);
        message = "services.distgvx: tls.certFile and tls.keyFile go together";
      }
    ];

    environment.systemPackages = [ cfg.package ];

    # Client mounts. Same mount point and same view on every node.
    fileSystems = lib.mkMerge [
      (lib.mkIf cfg.shares.nix.enable {
        "${cfg.shares.nix.mountpoint}" = {
          device = "${cfg.shares.nix.server}:${cfg.shares.nix.export}";
          fsType = "nfs";
          options = nfsOptions cfg.shares.nix.options;
        };
      })
      (lib.mkIf (cfg.shares.writable != [ ]) (
        lib.listToAttrs (
          map (share: {
            name = share.mountpoint;
            value = {
              device = "${share.server}:${share.export}";
              fsType = "nfs";
              options = nfsOptions ([ "rw" ] ++ share.options);
            };
          }) cfg.shares.writable
        )
      ))
    ];

    # Read-only store caching.
    services.cachefilesd.enable = lib.mkIf cfg.shares.nix.enable true;

    # Server side.
    services.nfs.server = lib.mkIf (cfg.role == "coordinator" && cfg.nfsServer.enable) {
      enable = true;
      inherit (cfg.nfsServer) exports;
    };
    networking.firewall.allowedTCPPorts = lib.mkIf (cfg.role == "coordinator") (
      lib.optional cfg.nfsServer.enable 2049
      ++ lib.optional cfg.openFirewall (lib.toInt (lib.last (lib.splitString ":" cfg.listen)))
    );

    systemd.services.distgvx-coordinator = lib.mkIf (cfg.role == "coordinator") {
      description = "distgvx coordinator";
      wantedBy = [ "multi-user.target" ];
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      # Not an argument: every local user can read those in /proc.
      environment = lib.mkIf (cfg.token != "") tokenEnvironment;
      serviceConfig = {
        ExecStart = utils.escapeSystemdExecArgs (
          [
            "${cfg.package}/bin/distgvx"
            "serve"
            "-listen"
            cfg.listen
            "-token-file-out"
            cfg.tokenFile
            "-pid-file"
            "/var/lib/distgvx/next-pid"
          ]
          ++ lib.optionals (cfg.tls.certFile != null) [
            "-tls-cert"
            cfg.tls.certFile
            "-tls-key"
            cfg.tls.keyFile
          ]
        );
        StateDirectory = "distgvx";
        # The coordinator only serves HTTP and writes its state directory and
        # the token file.
        ProtectSystem = "strict";
        ReadWritePaths = [ "-${builtins.dirOf cfg.tokenFile}" ];
        ProtectHome = "read-only";
        PrivateTmp = true;
        PrivateDevices = true;
        NoNewPrivileges = true;
        CapabilityBoundingSet = [ "CAP_NET_BIND_SERVICE" ];
        ProtectKernelTunables = true;
        ProtectKernelModules = true;
        ProtectControlGroups = true;
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_UNIX"
        ];
        RestrictNamespaces = true;
        LockPersonality = true;
        MemoryDenyWriteExecute = true;
        SystemCallArchitectures = "native";
        Restart = "on-failure";
        RestartSec = 2;
        DynamicUser = false;
      };
    };

    systemd.services.distgvx-node = lib.mkIf (cfg.role == "node") {
      description = "distgvx node agent";
      wantedBy = [ "multi-user.target" ];
      after = [
        "network-online.target"
        "remote-fs.target"
      ];
      wants = [ "network-online.target" ];
      requires = [ "remote-fs.target" ];
      environment = lib.mkIf (cfg.token != "") tokenEnvironment;
      serviceConfig = {
        ExecStart = utils.escapeSystemdExecArgs (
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
        StateDirectory = "distgvx";
        Restart = "always";
        RestartSec = 3;
        DynamicUser = false;
      };
    };

    systemd.tmpfiles.rules = lib.mkIf (cfg.role == "node") [
      "d ${cfg.node.metaDir} 0755 root root -"
    ];
  };
}

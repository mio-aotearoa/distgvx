# Boots the NixOS module: a coordinator with TLS and the NFS server, and a
# machine that mounts a share and runs a node. The node uses the host runtime,
# because the sandbox needs an image from the network, which a build has not.
{ module }:
{ lib, pkgs, ... }:
let
  certs = pkgs.runCommand "distgvx-test-certs" { nativeBuildInputs = [ pkgs.openssl ]; } ''
    mkdir $out
    openssl req -x509 -newkey rsa:2048 -nodes -days 36500 -subj /CN=head \
      -addext subjectAltName=DNS:head -keyout $out/key.pem -out $out/cert.pem
  '';
in
{
  name = "distgvx";

  nodes.head = {
    imports = [ module ];
    services.distgvx = {
      enable = true;
      role = "coordinator";
      listen = "0.0.0.0:7777";
      openFirewall = true;
      tls.certFile = "${certs}/cert.pem";
      tls.keyFile = "${certs}/key.pem";
      nfsServer.enable = true;
      nfsServer.clients = [ "worker" ];
    };
    systemd.tmpfiles.rules = [
      "d /srv/home 0755 root root -"
      "d /srv/workspace 0755 root root -"
    ];
  };

  nodes.worker = {
    imports = [ module ];
    services.distgvx = {
      enable = true;
      role = "node";
      coordinatorUrl = "https://head:7777";
      tls.caFile = "${certs}/cert.pem";
      node.shares = [ "/workspace:rw" ];
    };
    # A test VM ignores `fileSystems`, where shares.writable puts this mount.
    virtualisation.fileSystems."/workspace" = {
      device = "head:/srv/workspace";
      fsType = "nfs";
      options = [
        "hard"
        "nfsvers=4.2"
        "noatime"
        "_netdev"
      ];
    };
    # Started by the test, with the host runtime.
    systemd.services.distgvx-node = {
      wantedBy = lib.mkForce [ ];
      environment.PATH = lib.mkForce "/run/current-system/sw/bin";
      serviceConfig.ExecStart = lib.mkForce (
        "/run/current-system/sw/bin/distgvx node -runtime host -name worker"
        + " -coordinator https://head:7777 -ca-file ${certs}/cert.pem"
        + " -token-file /var/lib/distgvx/token -default-shares=false /workspace:rw"
      );
    };
  };

  testScript = ''
    from datetime import timedelta

    client = "distgvx {} -coordinator https://head:7777 -ca-file ${certs}/cert.pem -token-file /var/lib/distgvx/token "
    run = client.format("run")

    head.start()
    head.wait_for_open_port(7777)
    head.wait_for_unit("nfs-server.service")

    # The token is private, and the operator copies it to the node.
    assert head.succeed("stat -c %a /var/lib/distgvx/token").strip() == "600"
    token = head.succeed("cat /var/lib/distgvx/token").strip()
    worker.start()
    worker.wait_for_unit("remote-fs.target")
    worker.succeed(f"install -D -m 600 /dev/stdin /var/lib/distgvx/token <<< {token}")
    worker.systemctl("start distgvx-node.service")
    head.wait_until_succeeds(client.format("nodes") + "| grep -q ' up '", timeout=timedelta(seconds=60))

    # A process sees the shared path.
    head.succeed(run + "-- /bin/sh -c 'echo hello > /workspace/f'")
    assert head.succeed("cat /srv/workspace/f") == "hello\n"

    # A process and its client survive a coordinator restart, and PIDs go on.
    head.succeed("(" + run + "-- /bin/sh -c 'echo before; while ! test -e /workspace/go; do /run/current-system/sw/bin/sleep 0.2; done; echo after; exit 7' > /tmp/out 2>&1 || echo $? > /tmp/rc) > /dev/null 2>&1 & sleep 2")
    head.succeed("systemctl restart distgvx-coordinator.service")
    head.wait_for_open_port(7777)
    worker.succeed("touch /workspace/go")
    head.wait_until_succeeds("test -s /tmp/rc", timeout=timedelta(seconds=60))
    assert head.succeed("cat /tmp/rc").strip() == "7", head.succeed("cat /tmp/out")
    out = head.succeed("cat /tmp/out")
    assert "before" in out and "after" in out, out

    # Another token and plain http do not get in.
    head.fail("distgvx ps -coordinator https://head:7777 -ca-file ${certs}/cert.pem -token wrong")
    head.fail("distgvx ps -coordinator http://head:7777 -token-file /var/lib/distgvx/token")

    # The token and the PID counter outlive a reboot.
    head.shutdown()
    head.start()
    head.wait_for_open_port(7777)
    assert head.succeed("cat /var/lib/distgvx/token").strip() == token
    head.wait_until_succeeds(client.format("nodes") + "| grep -q ' up '", timeout=timedelta(seconds=60))
    pid = int(head.succeed(run + "-detach -- /bin/sh -c true"))
    assert pid > 1256, pid
    print(head.succeed("systemd-analyze security distgvx-coordinator.service | tail -1"))
  '';
}

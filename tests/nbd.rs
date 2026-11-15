mod common;

#[cfg(test)]
mod nbd {
    use super::common::*;
    use libublk::ctrl::UblkCtrl;
    use std::path::Path;
    use std::process::{Command, Stdio};

    fn support_nbd() -> bool {
        Command::new("nbdkit")
            .arg("--version")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map_or(false, |s| s.success())
    }

    /// nbdkit serving a memory export on a unix socket, killed on drop
    /// so a failing test does not leave it behind.
    struct NbdServer(std::process::Child);

    impl NbdServer {
        fn start(sock: &str) -> Self {
            let child = Command::new("nbdkit")
                .args(["-f", "-U", sock, "memory", "64M"])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .expect("start nbdkit");
            for _ in 0..100 {
                if Path::new(sock).exists() {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(50));
            }
            NbdServer(child)
        }

        fn kill(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    impl Drop for NbdServer {
        fn drop(&mut self) {
            self.kill();
        }
    }

    fn __test_ublk_add_del_nbd<F>(extra: &[&str], recover: bool, f: F)
    where
        F: Fn(&UblkCtrl, u32, usize),
    {
        let dir = tempfile::TempDir::new().unwrap();
        let sock = dir.path().join("nbd.sock");
        let sock_str = sock.to_string_lossy().to_string();
        let _server = NbdServer::start(&sock_str);

        let mut cmd_line = ["add", "nbd", "--unix", &sock_str].to_vec();
        cmd_line.extend_from_slice(extra);
        if recover {
            cmd_line.push("-r");
        }
        let ctrl = run_rublk_add_dev(cmd_line);
        f(&ctrl, 512, 64 * 1024 * 1024);
        run_rublk_del_dev(ctrl, false);
    }

    #[test]
    fn test_ublk_add_del_nbd() {
        if !support_ublk() || !support_nbd() {
            return;
        }
        let tf = |ctrl: &UblkCtrl, bs: u32, file_size: usize| {
            read_ublk_disk(ctrl);
            write_ublk_disk(ctrl, bs, file_size);
        };
        __test_ublk_add_del_nbd(&[], false, tf);
        __test_ublk_add_del_nbd(&["--send-zc"], false, tf);
        __test_ublk_add_del_nbd(&["-z"], false, tf);
        __test_ublk_add_del_nbd(&["-z", "--send-zc"], false, tf);
        __test_ublk_add_del_nbd(&["-q", "2"], false, tf);
    }

    #[test]
    fn test_ublk_format_mount_nbd() {
        if !support_ublk() || !support_nbd() {
            return;
        }
        __test_ublk_add_del_nbd(&[], false, |ctrl, _bs, _file_size| {
            ext4_format_and_mount(ctrl);
        });
        __test_ublk_add_del_nbd(&["-z", "--send-zc"], false, |ctrl, _bs, _file_size| {
            ext4_format_and_mount(ctrl);
        });
    }

    /// Kill the server while the device is idle: the receive task sees
    /// EOF and must poison the connection, so later IO fails promptly
    /// with an error instead of parking forever on a reply that never
    /// comes, and the device can still be deleted.
    #[test]
    fn test_ublk_nbd_server_gone() {
        if !support_ublk() || !support_nbd() {
            return;
        }
        for extra in [&[][..], &["-z"][..]] {
            let dir = tempfile::TempDir::new().unwrap();
            let sock = dir.path().join("nbd.sock");
            let sock_str = sock.to_string_lossy().to_string();
            let mut server = NbdServer::start(&sock_str);

            let mut cmd_line = ["add", "nbd", "--unix", &sock_str].to_vec();
            cmd_line.extend_from_slice(extra);
            let ctrl = run_rublk_add_dev(cmd_line);
            read_ublk_disk(&ctrl);

            server.kill();
            std::thread::sleep(std::time::Duration::from_millis(200));

            let dev_path = ctrl.get_bdev_path();
            let out = Command::new("timeout")
                .args([
                    "30",
                    "dd",
                    &format!("if={}", dev_path),
                    "of=/dev/null",
                    "bs=4096",
                    "count=1",
                    "iflag=direct",
                ])
                .output()
                .unwrap();
            assert_ne!(out.status.code(), Some(124), "IO on a dead connection hung");
            assert!(!out.status.success(), "IO on a dead connection must fail");

            run_rublk_del_dev(ctrl, false);
        }
    }

    #[test]
    fn test_ublk_nbd_recover() {
        if !support_ublk() || !support_nbd() {
            return;
        }
        __test_ublk_add_del_nbd(&[], true, |ctrl, _bs, _file_size| {
            run_ublk_recover(ctrl);
        });
    }

    #[test]
    fn test_ublk_nbd_shmem_zc() {
        if !support_ublk() || !support_shmem_zc() || !support_nbd() {
            return;
        }
        let Some(htlb) = HugetlbFile::new(8) else {
            return;
        };
        let htlb_path = htlb.path_str();
        let tf = |ctrl: &UblkCtrl, _bs: u32, _size: usize| {
            shmem_zc_io_check(ctrl, &htlb, true);
            shmem_zc_fio(ctrl, &htlb, true);
        };
        __test_ublk_add_del_nbd(&["--shmem-zc", "--htlb", &htlb_path], false, tf);
        __test_ublk_add_del_nbd(&["--shmem-zc", "--htlb", &htlb_path, "-z"], false, tf);
        __test_ublk_add_del_nbd(
            &["--shmem-zc", "--htlb", &htlb_path, "-z", "--send-zc"],
            false,
            tf,
        );
    }
}

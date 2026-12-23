use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

pub struct BrokerHarness {
    child: Child,
    pub addr: String,
    pub port: u16,
    dir: PathBuf,
    log_path: PathBuf,
}

impl BrokerHarness {
    pub fn bin() -> &'static str {
        env!("CARGO_BIN_EXE_datacore")
    }

    pub fn start() -> Self {
        Self::start_with_engine("memory")
    }

    pub fn start_with_engine(engine: &str) -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().unwrap().port();
        drop(listener);

        let unique = format!(
            "datacore-e2e-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        );
        let dir = std::env::temp_dir().join(unique);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let config_path = dir.join("config.toml");
        let config = format!(
            "[broker]\nhost = \"127.0.0.1\"\nport = {}\nbroker_id = 1\ncluster_id = \"rust-e2e\"\n\n[storage]\nengine = \"{}\"\n\n[storage.s3]\nbucket = \"datacore-test\"\nregion = \"us-east-1\"\n\n[logging]\nlevel = \"warn\"\noutput = \"stdout\"\n",
            port,
            engine.replace('\\', "\\\\").replace('"', "\\\"")
        );
        std::fs::write(&config_path, config).expect("write config");
        let log_path = dir.join("broker.log");
        let log = std::fs::File::create(&log_path).expect("create log");
        let log_err = log.try_clone().expect("clone log handle");

        let child = Command::new(Self::bin())
            .args([
                "broker",
                "start",
                &format!("--config={}", config_path.display()),
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(log_err))
            .spawn()
            .expect("spawn datacore broker");

        let mut harness = Self {
            child,
            addr: format!("127.0.0.1:{}", port),
            port,
            dir,
            log_path,
        };
        harness.wait_ready();
        harness
    }

    fn wait_ready(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Ok(Some(status)) = self.child.try_wait() {
                panic!(
                    "broker exited early with {}: {}",
                    status,
                    std::fs::read_to_string(&self.log_path).unwrap_or_default()
                );
            }
            if TcpStream::connect_timeout(
                &format!("127.0.0.1:{}", self.port).parse().unwrap(),
                Duration::from_millis(200),
            )
            .is_ok()
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!(
            "broker not ready on {}: {}",
            self.addr,
            std::fs::read_to_string(&self.log_path).unwrap_or_default()
        );
    }

    #[allow(dead_code)]
    pub fn cli(&self, args: &[&str]) -> std::process::Output {
        Command::new(Self::bin())
            .args(args)
            .output()
            .expect("run datacore cli")
    }
}

impl Drop for BrokerHarness {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

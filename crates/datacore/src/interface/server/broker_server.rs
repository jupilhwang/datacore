// TCP server for the Rust Kafka broker core.

use crate::config::Config;
use crate::infra::protocol::kafka::{BrokerStore, KafkaBroker};
use crate::infra::storage::plugins::memory::MemoryStore;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

pub struct BrokerServer {
    broker: Arc<KafkaBroker>,
    max_request_size: usize,
}

impl BrokerServer {
    pub fn new(config: Config, store: Arc<MemoryStore>) -> Self {
        let shared: Arc<dyn BrokerStore> = store;
        Self::new_with_store(config, shared)
    }

    pub fn new_with_store(config: Config, store: Arc<dyn BrokerStore>) -> Self {
        let max_request_size = if config.broker.max_request_size <= 0 {
            100 * 1024 * 1024
        } else {
            config.broker.max_request_size as usize
        };
        Self {
            broker: Arc::new(KafkaBroker::new_with_store(config, store)),
            max_request_size,
        }
    }

    pub fn broker(&self) -> &Arc<KafkaBroker> {
        &self.broker
    }

    pub fn serve(self, listener: TcpListener) -> Result<(), String> {
        for incoming in listener.incoming() {
            match incoming {
                Ok(stream) => {
                    let broker = Arc::clone(&self.broker);
                    let max_size = self.max_request_size;
                    thread::spawn(move || {
                        if let Err(e) = handle_connection(stream, broker, max_size) {
                            eprintln!("[datacore] connection error: {}", e);
                        }
                    });
                }
                Err(e) => eprintln!("[datacore] accept error: {}", e),
            }
        }
        Ok(())
    }
}

fn handle_connection(
    mut stream: TcpStream,
    broker: Arc<KafkaBroker>,
    max_request_size: usize,
) -> Result<(), String> {
    let _ = stream.set_nodelay(true);
    loop {
        let mut len_buf = [0u8; 4];
        match stream.read_exact(&mut len_buf) {
            Ok(()) => {}
            Err(e)
                if e.kind() == std::io::ErrorKind::UnexpectedEof
                    || e.kind() == std::io::ErrorKind::ConnectionReset =>
            {
                return Ok(());
            }
            Err(e) => return Err(format!("read size failed: {}", e)),
        }
        let size = i32::from_be_bytes(len_buf);
        if size <= 0 || size as usize > max_request_size {
            return Err(format!("invalid request size: {}", size));
        }
        let mut payload = vec![0u8; size as usize];
        stream
            .read_exact(&mut payload)
            .map_err(|e| format!("read payload failed: {}", e))?;
        let response = match broker.handle_request(&payload) {
            Ok(r) => r,
            Err(e) => return Err(format!("handle request failed: {}", e)),
        };
        let mut frame = Vec::with_capacity(4 + response.len());
        frame.extend_from_slice(&(response.len() as i32).to_be_bytes());
        frame.extend_from_slice(&response);
        stream
            .write_all(&frame)
            .map_err(|e| format!("write response failed: {}", e))?;
        stream
            .flush()
            .map_err(|e| format!("flush response failed: {}", e))?;
    }
}

/// Starts a broker server on an already-bound listener in a background thread.
pub fn start_on_listener(
    config: Config,
    store: Arc<MemoryStore>,
    listener: TcpListener,
) -> (SocketAddr, JoinHandle<()>) {
    let addr = listener.local_addr().expect("listener local addr");
    let server = BrokerServer::new(config, store);
    let handle = thread::spawn(move || {
        if let Err(e) = server.serve(listener) {
            eprintln!("[datacore] server stopped: {}", e);
        }
    });
    (addr, handle)
}

pub fn start_on_listener_with_store(
    config: Config,
    store: Arc<dyn BrokerStore>,
    listener: TcpListener,
) -> (SocketAddr, JoinHandle<()>) {
    let addr = listener.local_addr().expect("listener local addr");
    let server = BrokerServer::new_with_store(config, store);
    let handle = thread::spawn(move || {
        if let Err(e) = server.serve(listener) {
            eprintln!("[datacore] server stopped: {}", e);
        }
    });
    (addr, handle)
}

/// Binds and serves the broker on config.broker.host:config.broker.port.
pub fn run_broker_server(config: Config, store: Arc<MemoryStore>) -> Result<(), String> {
    let shared: Arc<dyn BrokerStore> = store;
    run_broker_server_with_store(config, shared)
}

pub fn run_broker_server_with_store(
    config: Config,
    store: Arc<dyn BrokerStore>,
) -> Result<(), String> {
    let addr = format!("{}:{}", config.broker.host, config.broker.port);
    let listener =
        TcpListener::bind(&addr).map_err(|e| format!("failed to bind {}: {}", addr, e))?;
    eprintln!(
        "[datacore] Rust broker listening on {} (broker_id={}, cluster_id={}, storage={})",
        addr, config.broker.broker_id, config.broker.cluster_id, config.storage.engine
    );
    let server = BrokerServer::new_with_store(config, store);
    server.serve(listener)
}

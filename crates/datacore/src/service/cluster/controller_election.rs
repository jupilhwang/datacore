// Controller election via distributed lock with single-broker fallback.

use std::sync::atomic::{AtomicI32, Ordering};

static FALLBACK_CONTROLLER: AtomicI32 = AtomicI32::new(-1);

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl ControllerElector {
    pub fn try_become_controller(&mut self) -> Result<bool, String> {
        let holder = self.broker_id.to_string();
        let acquired = if let Some(lock_port) = self.lock_port.as_mut() {
            lock_port.try_acquire_lock(
                controller_lock_name.to_string(),
                holder.clone(),
                controller_lock_ttl_ms,
            )?
        } else {
            FALLBACK_CONTROLLER
                .compare_exchange(-1, self.broker_id, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
                || FALLBACK_CONTROLLER.load(Ordering::SeqCst) == self.broker_id
        };
        if acquired {
            let was_controller = self.is_controller;
            self.is_controller = true;
            self.lock_acquired = true;
            self.last_refresh = now_ms();
            let changed = self.controller_id != self.broker_id;
            self.controller_id = self.broker_id;
            if let Some(cb) = self.on_become_controller.as_ref() {
                if !was_controller {
                    cb();
                }
            }
            if changed {
                if let Some(cb) = self.on_controller_changed.as_ref() {
                    cb(self.broker_id);
                }
            }
            self.persist_controller_id(self.broker_id);
            Ok(true)
        } else {
            let _ = self.discover_controller();
            Ok(false)
        }
    }

    fn persist_controller_id(&mut self, controller_id: i32) {
        if let Some(port) = self.state_port.as_mut() {
            if let Ok(mut meta) = port.get_cluster_metadata() {
                meta.controller_id = controller_id;
                meta.updated_at = now_ms();
                let _ = port.update_cluster_metadata(meta);
            }
        }
    }

    pub fn refresh_controller_lock(&mut self) -> Result<bool, String> {
        if !self.lock_acquired || !self.is_controller {
            return Ok(false);
        }
        if let Some(lock_port) = self.lock_port.as_mut() {
            let ok = lock_port.refresh_lock(
                controller_lock_name.to_string(),
                self.broker_id.to_string(),
                controller_lock_ttl_ms,
            )?;
            if !ok {
                self.lose_controller_internal();
                return Ok(false);
            }
        } else if FALLBACK_CONTROLLER.load(Ordering::SeqCst) != self.broker_id {
            self.lose_controller_internal();
            return Ok(false);
        }
        self.last_refresh = now_ms();
        Ok(true)
    }

    pub fn resign_controller(&mut self) -> Result<(), String> {
        if let Some(lock_port) = self.lock_port.as_mut() {
            lock_port.release_lock(controller_lock_name.to_string(), self.broker_id.to_string())?;
        } else if FALLBACK_CONTROLLER.load(Ordering::SeqCst) == self.broker_id {
            let _ = FALLBACK_CONTROLLER.compare_exchange(
                self.broker_id,
                -1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
        self.lose_controller_internal();
        Ok(())
    }

    pub fn lose_controller_internal(&mut self) {
        let was_controller = self.is_controller;
        self.is_controller = false;
        self.lock_acquired = false;
        if was_controller {
            if let Some(cb) = self.on_lose_controller.as_ref() {
                cb();
            }
        }
        if self.controller_id == self.broker_id {
            self.controller_id = -1;
            self.persist_controller_id(-1);
            if let Some(cb) = self.on_controller_changed.as_ref() {
                cb(-1);
            }
        }
    }

    pub fn is_controller(&self) -> bool {
        self.is_controller
    }

    pub fn get_controller_id(&self) -> i32 {
        self.controller_id
    }

    pub fn discover_controller(&mut self) -> Result<i32, String> {
        if let Some(port) = self.state_port.as_mut() {
            if let Ok(meta) = port.get_cluster_metadata() {
                self.controller_id = meta.controller_id;
            }
        }
        Ok(self.controller_id)
    }

    pub fn start(&mut self) {
        self.running = true;
        if !self.is_controller {
            let _ = self.try_become_controller();
        }
    }

    pub fn stop(&mut self) {
        self.running = false;
        if self.is_controller {
            let _ = self.resign_controller();
        }
    }

    pub fn election_loop(&mut self) {
        if !self.running {
            return;
        }
        if self.is_controller {
            let _ = self.refresh_controller_lock();
        } else {
            let _ = self.try_become_controller();
        }
        let _ = self.discover_controller();
    }

    pub fn set_on_become_controller(&mut self, callback: Box<dyn Fn()>) {
        self.on_become_controller = Some(callback);
    }

    pub fn set_on_lose_controller(&mut self, callback: Box<dyn Fn()>) {
        self.on_lose_controller = Some(callback);
    }

    pub fn set_on_controller_changed(&mut self, callback: Box<dyn Fn(i32)>) {
        self.on_controller_changed = Some(callback);
    }
}

impl ControllerTaskRunner {
    pub fn add_task(
        &mut self,
        name: String,
        interval: i64,
        task: Box<dyn Fn() -> Result<(), String>>,
    ) {
        self.tasks.push(ControllerTask {
            name,
            interval,
            task: Some(task),
        });
    }

    pub fn start(&mut self) {
        self.running = true;
        for task in &mut self.tasks {
            if let Some(f) = &task.task {
                let _ = f();
            }
        }
    }

    pub fn stop(&mut self) {
        self.running = false;
    }

    pub fn run_task(&mut self, task: ControllerTask) {
        if let Some(f) = &task.task {
            if let Err(e) = f() {
                self.logger.error(
                    format!("controller task {} failed: {}", task.name, e),
                    Vec::new(),
                );
            }
        }
    }
}

pub const controller_lock_name: &'static str = "controller-election";

pub const controller_lock_ttl_ms: i64 = 30000;

pub const controller_refresh_interval_ms: i64 = 10000;

pub struct ControllerElector {
    pub broker_id: i32,
    pub lock_port: Option<Box<dyn crate::service::port::DistributedLockPort>>,
    pub state_port: Option<Box<dyn crate::service::port::ClusterStatePort>>,
    pub is_controller: bool,
    pub controller_id: i32,
    pub lock_acquired: bool,
    pub last_refresh: i64,
    pub lock: std::sync::RwLock<()>,
    pub running: bool,
    pub logger: Box<dyn crate::service::port::LoggerPort>,
    pub on_become_controller: Option<Box<dyn Fn()>>,
    pub on_lose_controller: Option<Box<dyn Fn()>>,
    pub on_controller_changed: Option<Box<dyn Fn(i32)>>,
}

pub struct ControllerElectorConfig {
    pub broker_id: i32,
    pub lock_ttl_ms: i64,
    pub refresh_interval_ms: isize,
}

pub fn new_controller_elector(
    config: ControllerElectorConfig,
    lock_port: Option<Box<dyn crate::service::port::DistributedLockPort>>,
    state_port: Option<Box<dyn crate::service::port::ClusterStatePort>>,
) -> Box<ControllerElector> {
    Box::new(ControllerElector {
        broker_id: config.broker_id,
        lock_port,
        state_port,
        is_controller: false,
        controller_id: -1,
        lock_acquired: false,
        last_refresh: 0,
        lock: std::sync::RwLock::new(()),
        running: false,
        logger: crate::service::port::logger_port::new_noop_logger(),
        on_become_controller: None,
        on_lose_controller: None,
        on_controller_changed: None,
    })
}

pub struct ControllerTask {
    pub name: String,
    pub interval: i64,
    pub task: Option<Box<dyn Fn() -> Result<(), String>>>,
}

pub struct ControllerTaskRunner {
    pub elector: Box<ControllerElector>,
    pub tasks: Vec<ControllerTask>,
    pub running: bool,
    pub logger: Box<dyn crate::service::port::LoggerPort>,
}

pub fn new_controller_task_runner(elector: Box<ControllerElector>) -> Box<ControllerTaskRunner> {
    Box::new(ControllerTaskRunner {
        elector,
        tasks: Vec::new(),
        running: false,
        logger: crate::service::port::logger_port::new_noop_logger(),
    })
}

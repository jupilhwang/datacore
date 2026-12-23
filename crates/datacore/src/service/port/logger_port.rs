// DataCore Rust implementation.

impl NoopLogger {
    pub fn debug(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        todo!()
    }
    pub fn info(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        todo!()
    }
    pub fn warn(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        todo!()
    }
    pub fn error(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        todo!()
    }
    pub fn trace(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        todo!()
    }
}

pub trait LoggerPort {
    fn debug(&mut self, msg: String, fields: Vec<crate::service::port::LogField>)
    where
        Self: Sized;
    fn info(&mut self, msg: String, fields: Vec<crate::service::port::LogField>)
    where
        Self: Sized;
    fn warn(&mut self, msg: String, fields: Vec<crate::service::port::LogField>)
    where
        Self: Sized;
    fn error(&mut self, msg: String, fields: Vec<crate::service::port::LogField>)
    where
        Self: Sized;
    fn trace(&mut self, msg: String, fields: Vec<crate::service::port::LogField>)
    where
        Self: Sized;
}

pub struct NoopLogger {}

pub fn new_noop_logger() -> Box<NoopLogger> {
    todo!()
}

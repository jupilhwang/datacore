// Logger port and no-op implementation.

impl NoopLogger {
    pub fn debug(&mut self, _msg: String, _fields: Vec<crate::service::port::LogField>) {}
    pub fn info(&mut self, _msg: String, _fields: Vec<crate::service::port::LogField>) {}
    pub fn warn(&mut self, _msg: String, _fields: Vec<crate::service::port::LogField>) {}
    pub fn error(&mut self, _msg: String, _fields: Vec<crate::service::port::LogField>) {}
    pub fn trace(&mut self, _msg: String, _fields: Vec<crate::service::port::LogField>) {}
}

impl LoggerPort for NoopLogger {
    fn debug(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        NoopLogger::debug(self, msg, fields);
    }
    fn info(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        NoopLogger::info(self, msg, fields);
    }
    fn warn(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        NoopLogger::warn(self, msg, fields);
    }
    fn error(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        NoopLogger::error(self, msg, fields);
    }
    fn trace(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        NoopLogger::trace(self, msg, fields);
    }
}

pub trait LoggerPort {
    fn debug(&mut self, msg: String, fields: Vec<crate::service::port::LogField>);
    fn info(&mut self, msg: String, fields: Vec<crate::service::port::LogField>);
    fn warn(&mut self, msg: String, fields: Vec<crate::service::port::LogField>);
    fn error(&mut self, msg: String, fields: Vec<crate::service::port::LogField>);
    fn trace(&mut self, msg: String, fields: Vec<crate::service::port::LogField>);
}

pub struct NoopLogger {}

pub fn new_noop_logger() -> Box<NoopLogger> {
    Box::new(NoopLogger {})
}

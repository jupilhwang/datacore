// LoggerAdapter wraps observability.Logger for the port.LoggerPort interface.

impl LoggerAdapter {
    pub fn debug(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        self.logger.debug(msg, fields);
    }
    pub fn info(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        self.logger.info(msg, fields);
    }
    pub fn warn(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        self.logger.warn(msg, fields);
    }
    pub fn error(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        self.logger.error(msg, fields);
    }
    pub fn trace(&mut self, msg: String, fields: Vec<crate::service::port::LogField>) {
        self.logger.trace(msg, fields);
    }
}

pub struct LoggerAdapter {
    pub logger: Box<crate::infra::observability::Logger>,
}

pub fn new_logger_adapter(logger: Box<crate::infra::observability::Logger>) -> Box<LoggerAdapter> {
    Box::new(LoggerAdapter { logger })
}

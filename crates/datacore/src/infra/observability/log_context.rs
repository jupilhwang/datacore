// Shared structured logging helper.

pub fn log_with_context(
    prefix: String,
    level: crate::infra::observability::LogLevel,
    component: String,
    message: String,
    context: std::collections::HashMap<String, String>,
) {
    use crate::infra::observability::logger::get_named_logger;
    let mut logger = get_named_logger(format!("{}.{}", prefix, component));
    match level {
        crate::infra::observability::LogLevel::trace
        | crate::infra::observability::LogLevel::debug => logger.debug_map(message, context),
        crate::infra::observability::LogLevel::info => logger.info_map(message, context),
        crate::infra::observability::LogLevel::warn => logger.warn_map(message, context),
        crate::infra::observability::LogLevel::error => logger.error_map(message, context),
        crate::infra::observability::LogLevel::fatal => logger.fatal_map(message, context),
    }
}

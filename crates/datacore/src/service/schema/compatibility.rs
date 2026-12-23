// Schema compatibility dispatcher.

pub fn check_backward_compatible(
    old_schema: String,
    new_schema: String,
    schema_type: crate::domain::SchemaType,
) -> bool {
    match schema_type {
        crate::domain::SchemaType::avro => {
            crate::service::schema::avro_compatibility::check_avro_backward_compatible(
                old_schema, new_schema,
            )
        }
        crate::domain::SchemaType::json => {
            crate::service::schema::json_compatibility::check_json_backward_compatible(
                old_schema, new_schema,
            )
        }
        crate::domain::SchemaType::protobuf => {
            crate::service::schema::protobuf_compatibility::check_protobuf_backward_compatible(
                old_schema, new_schema,
            )
        }
    }
}

pub fn check_forward_compatible(
    old_schema: String,
    new_schema: String,
    schema_type: crate::domain::SchemaType,
) -> bool {
    match schema_type {
        crate::domain::SchemaType::avro => {
            crate::service::schema::avro_compatibility::check_avro_forward_compatible(
                old_schema, new_schema,
            )
        }
        crate::domain::SchemaType::json => {
            crate::service::schema::json_compatibility::check_json_forward_compatible(
                old_schema, new_schema,
            )
        }
        crate::domain::SchemaType::protobuf => {
            crate::service::schema::protobuf_compatibility::check_protobuf_forward_compatible(
                old_schema, new_schema,
            )
        }
    }
}

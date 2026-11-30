use delta_kernel::schema::{ColumnMetadataKey, MetadataValue, PrimitiveType, StructField};
use delta_kernel::table_configuration::TableConfiguration;
use delta_kernel::transforms::{SchemaTransform, transform_output_type};
use serde::Deserialize;

use super::TransactionError;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TypeChange {
    from_type: PrimitiveType,
    to_type: PrimitiveType,
}

impl TypeChange {
    fn is_supported(&self) -> bool {
        use PrimitiveType::*;
        match (&self.from_type, &self.to_type) {
            (Byte, Short | Integer | Long | Double)
            | (Short, Integer | Long | Double)
            | (Integer, Long | Double)
            | (Date, TimestampNtz) => true,
            // File skipping would read stats written as float 3.14 as the double 3.14, below the
            // widened value 3.140000104904175, and skip files that match.
            (Float, Double) => false,
            (from, Decimal(to)) => {
                let (integer_digits, scale) = match from {
                    Byte | Short | Integer => (10, 0),
                    Long => (20, 0),
                    Decimal(d) => (d.precision() - d.scale(), d.scale()),
                    _ => return false,
                };
                to.precision() - to.scale() >= integer_digits && to.scale() >= scale
            }
            _ => false,
        }
    }
}

pub(super) fn validate(config: &TableConfiguration) -> Result<(), TransactionError> {
    ValidateTypeChanges.transform_struct(&config.logical_schema())
}

struct ValidateTypeChanges;

impl<'a> SchemaTransform<'a> for ValidateTypeChanges {
    transform_output_type!(|'a, T| Result<(), TransactionError>);

    fn transform_struct_field(&mut self, field: &'a StructField) -> Result<(), TransactionError> {
        if let Some(history) = field.get_config_value(&ColumnMetadataKey::TypeChanges) {
            let unsupported = |reason| TransactionError::UnsupportedTypeChanges {
                field: field.name().clone(),
                reason,
            };
            let MetadataValue::Other(serde_json::Value::Array(changes)) = history else {
                return Err(unsupported("expected an array of type changes".into()));
            };
            for change in changes {
                let change =
                    TypeChange::deserialize(change).map_err(|err| unsupported(err.to_string()))?;
                if !change.is_supported() {
                    return Err(unsupported(format!(
                        "unsupported change from {} to {}",
                        change.from_type, change.to_type
                    )));
                }
            }
        }
        self.recurse_into_struct_field(field)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case("integer", "decimal(12,2)", true)]
    #[case("integer", "decimal(11,2)", false)]
    #[case("long", "decimal(20,0)", true)]
    #[case("long", "decimal(19,0)", false)]
    #[case("decimal(9,2)", "decimal(10,3)", true)]
    #[case("decimal(9,2)", "decimal(10,4)", false)]
    #[case("decimal(9,2)", "decimal(10,1)", false)]
    #[case("integer", "double", true)]
    #[case("long", "double", false)]
    #[case("float", "double", false)]
    fn supported_type_changes(#[case] from: &str, #[case] to: &str, #[case] supported: bool) {
        let change: TypeChange = serde_json::from_value(serde_json::json!({
            "fromType": from, "toType": to,
        }))
        .unwrap();
        assert_eq!(change.is_supported(), supported);
    }
}

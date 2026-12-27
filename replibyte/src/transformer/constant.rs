use crate::transformer::Transformer;
use crate::types::Column;
use serde::{Deserialize, Serialize};

#[derive(Debug, Default, PartialEq, Serialize, Deserialize, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct ConstantTransformerOptions {
    #[serde(
        deserialize_with = "deserialize_integer",
        serialize_with = "serialize_integer"
    )]
    integer: i128,
    float: f64,
    string: String,
}

// Flattened YAML options pass through Serde's 64-bit buffered number types.
// Accept a quoted decimal as well so larger values never pass through f64.
fn deserialize_integer<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<i128, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Integer {
        Signed(i64),
        Unsigned(u64),
        Decimal(String),
    }
    match Integer::deserialize(deserializer)? {
        Integer::Signed(n) => Ok(n.into()),
        Integer::Unsigned(n) => Ok(n.into()),
        Integer::Decimal(s) => s.parse().map_err(serde::de::Error::custom),
    }
}

fn serialize_integer<S: serde::Serializer>(value: &i128, serializer: S) -> Result<S::Ok, S::Error> {
    if let Ok(n) = i64::try_from(*value) {
        serializer.serialize_i64(n)
    } else {
        serializer.collect_str(value)
    }
}

#[derive(Default)]
pub struct ConstantTransformer {
    database_name: String,
    table_name: String,
    column_name: String,
    options: ConstantTransformerOptions,
}

impl ConstantTransformer {
    pub fn new<S>(
        database_name: S,
        table_name: S,
        column_name: S,
        options: ConstantTransformerOptions,
    ) -> Self
    where
        S: Into<String>,
    {
        ConstantTransformer {
            table_name: table_name.into(),
            column_name: column_name.into(),
            database_name: database_name.into(),
            options,
        }
    }
}

impl Transformer for ConstantTransformer {
    fn id(&self) -> &str {
        "constant"
    }

    fn description(&self) -> &str {
        "Replace integer, floating-point and string values with configured constants."
    }

    fn database_name(&self) -> &str {
        self.database_name.as_str()
    }

    fn table_name(&self) -> &str {
        self.table_name.as_str()
    }

    fn column_name(&self) -> &str {
        self.column_name.as_str()
    }

    fn transform(&self, column: Column) -> Column {
        match column {
            Column::NumberValue(name, _) => Column::NumberValue(name, self.options.integer),
            Column::FloatNumberValue(name, _) => Column::FloatNumberValue(name, self.options.float),
            Column::StringValue(name, _) => Column::StringValue(name, self.options.string.clone()),
            other => other,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::config::ColumnConfig;
    use crate::types::Column;

    #[test]
    fn constant_accepts_wide_integers() {
        let config: ColumnConfig = serde_yaml::from_str(
            "name: total\ntransformer_name: constant\ntransformer_options: {integer: 18446744073709551615}",
        )
        .unwrap();
        let transformer = config
            .transformer
            .transformer("public", "invoices", "total");
        let result = transformer.transform(Column::NumberValue("total".into(), 1));
        assert_eq!(result.number_value(), Some(&i128::from(u64::MAX)));
    }

    #[test]
    fn constant_round_trips_signed_limits_and_rejects_overflow() {
        for n in [i128::MIN, i128::MAX] {
            let config: ColumnConfig = serde_yaml::from_str(&format!(
                "name: total\ntransformer_name: constant\ntransformer_options: {{integer: '{n}'}}"
            ))
            .unwrap();
            let encoded = serde_yaml::to_string(&config).unwrap();
            assert_eq!(
                serde_yaml::from_str::<ColumnConfig>(&encoded).unwrap(),
                config
            );
            let transformer = config
                .transformer
                .transformer("public", "invoices", "total");
            let result = transformer.transform(Column::NumberValue("total".into(), 1));
            assert_eq!(result.number_value(), Some(&n));
        }
        for invalid in ["1.2", "'170141183460469231731687303715884105728'"] {
            let yaml = format!("name: total\ntransformer_name: constant\ntransformer_options: {{integer: {invalid}}}");
            assert!(serde_yaml::from_str::<ColumnConfig>(&yaml).is_err());
        }
    }

    #[test]
    fn replaces_values_without_changing_column_types() {
        let config: ColumnConfig = serde_yaml::from_str(
            r#"
name: total
transformer_name: constant
transformer_options:
  integer: 5000000000
  float: 2.75
  string: "fixed"
"#,
        )
        .unwrap();
        let transformer = config
            .transformer
            .transformer("public", "invoices", &config.name);
        assert_eq!(transformer.id(), "constant");
        assert_eq!(transformer.column_name(), "total");

        let int = transformer.transform(Column::NumberValue("total".into(), 123));
        assert_eq!(int.number_value(), Some(&5000000000));
        let float = transformer.transform(Column::FloatNumberValue("total".into(), 42.5));
        assert_eq!(float.float_number_value(), Some(&2.75));
        let text = transformer.transform(Column::StringValue("total".into(), "original".into()));
        assert_eq!(text.name(), "total");
        assert_eq!(text.string_value(), Some("fixed"));
        assert!(matches!(
            transformer.transform(Column::None("total".into())),
            Column::None(_)
        ));
    }

    #[test]
    fn omitted_types_use_constants_instead_of_the_original_values() {
        let config: ColumnConfig = serde_yaml::from_str(
            "name: total\ntransformer_name: constant\ntransformer_options: {float: 1.5}",
        )
        .unwrap();
        let transformer = config
            .transformer
            .transformer("public", "invoices", "total");
        let int = transformer.transform(Column::NumberValue("total".into(), 123));
        let text = transformer.transform(Column::StringValue("total".into(), "original".into()));
        assert_eq!(int.number_value(), Some(&0));
        assert_eq!(text.string_value(), Some(""));
    }

    #[test]
    fn rejects_unknown_options() {
        let config = "name: total\ntransformer_name: constant\ntransformer_options: {intger: 1}";
        assert!(serde_yaml::from_str::<ColumnConfig>(config).is_err());
    }
}

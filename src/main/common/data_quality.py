from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DecimalType, TimestampType, DoubleType
import json


class DataQualityEngine:
    def __init__(self, spark, rules_path):
        try:
            rules_df = spark.read.text(rules_path)
            rules_json_str = "".join([row.value for row in rules_df.collect()])
            self.rules = json.loads(rules_json_str)
            print(f"Successfully loaded DQ rules from: {rules_path}")
        except Exception as e:
            print(f"Error loading DQ rules from {rules_path}: {str(e)}")
            self.rules = {}

    def _get_real_col_name(self, df, target_col):
        """Finds the actual column name in the DF regardless of case."""
        for actual_col in df.columns:
            if actual_col.lower() == target_col.lower():
                return actual_col
        return None

    def validate_completeness(self, df, table_name):
        mandatory_cols = self.rules.get(table_name, {}).get("completeness", [])
        for col_name in mandatory_cols:
            real_col = self._get_real_col_name(df, col_name)
            if real_col:
                # Trim whitespace and check for null/empty
                df = df.withColumn(real_col, F.trim(F.col(real_col)))
                df = df.filter((F.col(real_col).isNotNull()) & (F.col(real_col) != ""))
            else:
                print(f"Warning: Completeness column '{col_name}' not found in {table_name}. Skipping check.")
        return df

    def validate_uniqueness(self, df, table_name):
        unique_cols = self.rules.get(table_name, {}).get("uniqueness", [])
        real_unique_cols = [self._get_real_col_name(df, c) for c in unique_cols if self._get_real_col_name(df, c)]
        if real_unique_cols:
            df = df.dropDuplicates(real_unique_cols)
        return df

    def validate_data_types(self, df, table_name):
        type_rules = self.rules.get(table_name, {}).get("data_types", {})
        for col_name, d_type in type_rules.items():
            real_col = self._get_real_col_name(df, col_name)
            if real_col:
                if d_type == "int":
                    df = df.withColumn(real_col, F.col(real_col).cast(IntegerType()))
                elif d_type == "double":
                    df = df.withColumn(real_col, F.col(real_col).cast(DoubleType()))
                elif d_type == "decimal(10,2)":
                    df = df.withColumn(real_col, F.col(real_col).cast(DecimalType(10, 2)))
                elif d_type == "timestamp":
                    df = df.withColumn(real_col, F.to_timestamp(F.col(real_col)))

                # Critical: Check if the cast actually worked
                df = df.filter(F.col(real_col).isNotNull())
            else:
                print(f"Warning: Data type column '{col_name}' not found in {table_name}.")
        return df

    def validate_business_rules(self, df, table_name):
        biz_rules = self.rules.get(table_name, {}).get("business_rules", {})

        # We only apply business rules if the specific column exists
        status_col = self._get_real_col_name(df, "order_status")
        if "valid_statuses" in biz_rules and status_col:
            df = df.filter(F.col(status_col).isin(biz_rules["valid_statuses"]))

        qty_col = self._get_real_col_name(df, "quantity")
        if "min_quantity" in biz_rules and qty_col:
            df = df.filter(F.col(qty_col) >= biz_rules["min_quantity"])

        email_col = self._get_real_col_name(df, "email")
        if "email_regex" in biz_rules and email_col:
            df = df.filter(F.col(email_col).rlike(biz_rules["email_regex"]))

        return df

    def run_all_checks(self, df, table_name):
        if table_name not in self.rules:
            print(f"No rules found for {table_name}. Passing through raw data.")
            return df
        df = self.validate_completeness(df, table_name)
        df = self.validate_uniqueness(df, table_name)
        df = self.validate_data_types(df, table_name)
        df = self.validate_business_rules(df, table_name)
        return df
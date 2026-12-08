from pyspark.sql.types import *
from weaviate.classes.config import DataType, Property


person_collection = "Person"
person_properties = [
    Property(name="firstName", data_type=DataType.TEXT),
    Property(name="lastName", data_type=DataType.TEXT),
    Property(name="isAlive", data_type=DataType.BOOL),
    Property(name="profession", data_type=DataType.TEXT),
    Property(name="description", data_type=DataType.TEXT_ARRAY),
    Property(
        name="address",
        data_type=DataType.OBJECT,
        nested_properties=[
            Property(name="city", data_type=DataType.TEXT),
            Property(name="state", data_type=DataType.TEXT),
            Property(name="zipcode", data_type=DataType.INT),
            Property(name="country", data_type=DataType.TEXT),
        ],
    ),
    Property(
        name="phoneNumbers",
        data_type=DataType.OBJECT_ARRAY,
        nested_properties=[
            Property(name="number", data_type=DataType.TEXT),
            Property(name="country", data_type=DataType.TEXT),
        ],
    ),
]


spark_person_schema = StructType([
    StructField("id_column", StringType()),
    StructField("firstName", StringType()),
    StructField("lastName", StringType()),
    StructField("isAlive", BooleanType()),
    StructField("profession", StringType()),
    StructField("description", ArrayType(StringType())),
    StructField("address", StructType([StructField("city", StringType()), StructField("state", StringType()), StructField("zipcode", IntegerType()), StructField("country", StringType())])),
    StructField("phoneNumbers", ArrayType(StructType([StructField("number", StringType()), StructField("country", StringType())]))),
])

from pyspark.sql.types import *
from weaviate.classes.config import DataType, Property


byov_collection = "BringYourOwnVector"
byov_description = "Collection to test bringing your own vectors"
byov_properties = [
    Property(name="title", data_type=DataType.TEXT),
]


spark_byov_schema = StructType([
    StructField("title", StringType()),
    StructField("id_column", StringType()),
    StructField("embedding", ArrayType(FloatType()))
])

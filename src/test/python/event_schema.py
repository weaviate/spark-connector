from pyspark.sql.types import *
from weaviate.classes.config import DataType, Property


event_collection = "Event"
event_description = "A page on the internet"
event_properties = [
    # Property(name="domain", data_type=DataType.TEXT, description="Domain of the page"),
    # Property(name="og_url", data_type=DataType.TEXT, description="URL of the page"),
    # Property(name="title", data_type=DataType.TEXT, description="Title of the page"),
    Property(name="moneyline", data_type=DataType.TEXT, description="MONEY"),
    # Property(name="game_clock", data_type=DataType.TEXT, description="time left"),
    Property(name="current_period", data_type=DataType.TEXT, description="current period"),
    Property(name="is_live", data_type=DataType.BOOL, description="is_live"),
    # Property(name="over_under", data_type=DataType.TEXT, description="over_under"),
    Property(name="plays", data_type=DataType.TEXT_ARRAY, description="lotta plays"),
    Property(name="scores", data_type=DataType.TEXT_ARRAY, description="lotta scores"),
    Property(name="teams", data_type=DataType.TEXT_ARRAY, description="lotta teams"),
]


spark_event_schema = StructType([
#    StructField("domain", StringType()),
#    StructField("og_url", StringType()),
#    StructField("title", StringType()),
    StructField("scores", ArrayType(StringType())),
    StructField("teams", ArrayType(StringType())),
    StructField("moneyline", StringType()),
    StructField("id_column", StringType()),
#    StructField("over_under", StringType()),
    StructField("current_period", StringType()),
#    StructField("game_clock", StringType()),
    StructField("is_live", BooleanType()),
#    StructField("show_game", BooleanType()),
#    StructField("game_id", StringType()),
    StructField("plays", ArrayType(StringType())),
#    StructField("hardcoded", ArrayType(StringType())),
#    StructField("search_terms", ArrayType(StringType())),
])
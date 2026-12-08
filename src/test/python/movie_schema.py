from weaviate.classes.config import DataType, Property


movie_collection = "Movies"
movie_description = "A collection of movies with title, description, director, actors, rating, etc."
movie_properties = [
    Property(name="movie_id", data_type=DataType.NUMBER, description="The id of the movie"),
    Property(name="best_rating", data_type=DataType.NUMBER, description="best rating of the movie"),
    Property(name="worst_rating", data_type=DataType.NUMBER, description="worst rating of the movie"),
    Property(name="url", data_type=DataType.TEXT, description="The IMBD url of the movie"),
    Property(name="title", data_type=DataType.TEXT, description="The name of the movie"),
    Property(name="poster_link", data_type=DataType.TEXT, description="The poster link of the movie"),
    Property(name="genres", data_type=DataType.TEXT, description="The genres of the movie"),
    Property(name="actors", data_type=DataType.TEXT, description="The actors of the movie"),
    Property(name="director", data_type=DataType.TEXT, description="Director of the movie"),
    Property(name="description", data_type=DataType.TEXT, description="overview of the movie"),
    Property(name="date_published", data_type=DataType.TEXT, description="The date on which movie was published"),
    Property(name="keywords", data_type=DataType.TEXT, description="main keywords of the movie"),
    Property(name="rating_value", data_type=DataType.NUMBER, description="rating value of the movie"),
    Property(name="review_aurthor", data_type=DataType.TEXT, description="aurthor of the review"),
    Property(name="review_date", data_type=DataType.TEXT, description="date of review"),
    Property(name="review_body", data_type=DataType.TEXT, description="body of the review"),
    Property(name="duration", data_type=DataType.TEXT, description="the duration of the review"),
]

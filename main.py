from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, lit


def get_products_with_categories(products_df: DataFrame, 
                                  categories_df: DataFrame, 
                                  relations_df: DataFrame) -> DataFrame:
    """
    Возвращает датафрейм с парами (Имя продукта, Имя категории)
    и добавляет продукты без категорий.
    """
    
    # Левое соединение продуктов с таблицей связей, чтобы не потерять продукты без категорий
    joined = products_df.join(relations_df, on="product_id", how="left")

    # Левое соединение с таблицей категорий
    result = joined.join(categories_df, on="category_id", how="left")

    # Выбираем нужные колонки
    result = result.select(
        col("product_name"),
        col("category_name")
    )

    return result
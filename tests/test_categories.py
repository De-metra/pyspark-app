import unittest
from pyspark.sql import SparkSession
from main import get_products_with_categories


class TestProductsWithCategories(unittest.TestCase):
    
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .appName("ProductsCategoriesTest") \
            .master("local[2]") \
            .getOrCreate()
    
    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
    
    def setUp(self):
        """Подготовка тестовых DataFrame перед каждым тестом"""
        self.products_df = self.spark.createDataFrame([
            (1, "Хлеб"),
            (2, "Молоко"),
            (3, "Яблоко"),
            (4, "Чай"),
        ], ["product_id", "product_name"])

        self.categories_df = self.spark.createDataFrame([
            (10, "Еда"),
            (20, "Напитки")
        ], ["category_id", "category_name"])

        self.relations_df = self.spark.createDataFrame([
            (1, 10),
            (2, 10),
            (4, 20)
        ], ["product_id", "category_id"])

    def test_product_with_category(self):
        """Тест корректного сопоставления продуктов и категорий"""
        result = get_products_with_categories(
            self.products_df, self.categories_df, self.relations_df
        )

        expected = {
            ("Хлеб", "Еда"),
            ("Молоко", "Еда"),
            ("Чай", "Напитки"),
            ("Яблоко", None)
        }

        result_set = {(row["product_name"], row["category_name"]) for row in result.collect()}
        self.assertEqual(result_set, expected)

    def test_no_categories(self):
        """Тест, если у всех продуктов нет категорий"""
        empty_relations = self.spark.createDataFrame([], ["product_id", "category_id"])
        result = get_products_with_categories(
            self.products_df, self.categories_df, empty_relations
        )

        result_rows = result.collect()
        # У всех категорий должно быть None
        self.assertTrue(all(r["category_name"] is None for r in result_rows))
        self.assertEqual(len(result_rows), 4)

    def test_no_products(self):
        """Тест, если таблица продуктов пуста"""
        empty_products = self.spark.createDataFrame([], ["product_id", "product_name"])
        result = get_products_with_categories(
            empty_products, self.categories_df, self.relations_df
        )

        self.assertEqual(result.count(), 0)

    def test_extra_category_unused(self):
        """Тест, если категория есть, но ни к одному продукту не привязана"""
        # Добавим новую категорию без связей
        categories_extra = self.categories_df.union(
            self.spark.createDataFrame([(30, "Овощи")], ["category_id", "category_name"])
        )

        result = get_products_with_categories(
            self.products_df, categories_extra, self.relations_df
        )

        # Ожидаем, что ничего не изменилось, т.к. связей с категорией (30) нет
        expected_products = {"Хлеб", "Молоко", "Яблоко", "Чай"}
        result_products = {r["product_name"] for r in result.collect()}
        self.assertEqual(result_products, expected_products)


if __name__ == "__main__":
    unittest.main()